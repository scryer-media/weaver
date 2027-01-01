// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// `tests` tests, part of a mechanical split of the original file.

use super::*;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::history::event_kind::EventKind;
use weaver_server_core::history::nzbget_state::HistoryNzbgetStateQueries;
use weaver_server_core::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::history::timeline::HistoryTimelineQueries;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::jobs::persistence::JobsPersistenceQueries;
use weaver_server_core::jobs::repository::JobsRepositoryQueries;
use weaver_server_core::post_processing::callbacks::PostProcessingCallbacksQueries;
use weaver_server_core::post_processing::instances::PostProcessingInstancesQueries;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::proxies::ProxiesNetworkPersistenceQueries;
use weaver_server_core::rss::RssPersistenceQueries;
use weaver_server_core::servers::persistence::ServersPersistenceQueries;
use weaver_server_core::servers::repository::ServersRepositoryQueries;
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
use weaver_server_core::settings::queries::SettingsQueries;
use weaver_server_disk::store::{Disk, Location};

const RPC_EXTENSION_ORIGINS: [&str; 3] = [
    "chrome-extension://mpejfoghnejnbfkpbiafklkmlhebkapb",
    "moz-extension://00000000-0000-4000-8000-000000000000",
    "safari-web-extension://00000000-0000-4000-8000-000000000000",
];

#[tokio::test]
async fn nzbunity_connection_and_queue_requests_accept_basic_auth_without_rpc_id() {
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        api_key_cache("extension-key", CallerScope::Control),
    )
    .layer(cors_layer(&security, "").unwrap());

    // NZBUnity 2.1.4 tests the connection with status, then loads listgroups
    // and config for its queue. Its requests omit the JSON-RPC id.
    for origin in RPC_EXTENSION_ORIGINS {
        for method in ["status", "listgroups", "config"] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/jsonrpc")
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::AUTHORIZATION, basic_auth("extension-key"))
                        .header(header::ORIGIN, origin)
                        .body(Body::from(
                            serde_json::json!({"method": method, "params": []}).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{method}");
            assert_eq!(
                response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
                Some(&HeaderValue::from_static(origin)),
            );
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            crate::http::json_response::tests::written_as_before(&body);
            let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(payload["version"], "1.1");
            assert!(payload["error"].is_null(), "{method}: {payload}");
            if method == "status" {
                assert!(payload["result"]["ServerStandBy"].is_boolean());
                assert!(payload["result"]["DownloadRate"].is_number());
            } else {
                assert!(payload["result"].is_array(), "{method}: {payload}");
            }
        }
    }
}

#[tokio::test]
async fn nzbget_extension_preflight_is_limited_to_rpc_paths() {
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    for base_url in ["", "/weaver"] {
        let routes = nzbget_test_router(
            Database::open_in_memory().unwrap(),
            test_scheduler_handle(),
            test_config(),
            ApiKeyCache::default(),
        );
        let app = if base_url.is_empty() {
            routes
        } else {
            Router::new().nest(base_url, routes)
        }
        .layer(cors_layer(&security, base_url).unwrap());
        for origin in RPC_EXTENSION_ORIGINS {
            for suffix in ["/jsonrpc", "/xmlrpc", "/graphql", "/api/auth/csrf", "/"] {
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("OPTIONS")
                            .uri(format!("{base_url}{suffix}"))
                            .header(header::ORIGIN, origin)
                            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                            .header(
                                header::ACCESS_CONTROL_REQUEST_HEADERS,
                                "authorization,content-type",
                            )
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let headers = response.headers();
                if matches!(suffix, "/jsonrpc" | "/xmlrpc") {
                    assert_eq!(response.status(), StatusCode::OK);
                    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], origin);
                    assert!(
                        headers[header::ACCESS_CONTROL_ALLOW_METHODS]
                            .to_str()
                            .unwrap()
                            .split(',')
                            .any(|method| method.trim() == "POST")
                    );
                    let allowed = headers[header::ACCESS_CONTROL_ALLOW_HEADERS]
                        .to_str()
                        .unwrap();
                    assert!(allowed.contains("authorization"));
                    assert!(allowed.contains("content-type"));
                } else {
                    assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN));
                }
                assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
            }
        }
    }
}

#[tokio::test]
async fn nzbget_extension_cors_preserves_web_origin_allowlist() {
    let mut security = weaver_server_core::security::RuntimeSecurityConfig::default();
    security.cors_allowed_origins = vec!["https://allowed.example".to_string()];
    let app = Router::new().layer(cors_layer(&security, "").unwrap());
    for path in ["/jsonrpc", "/graphql"] {
        for origin in [
            "https://allowed.example",
            "https://untrusted.example",
            "null",
            "https://chrome-extension.example",
            "chrome-extension://extension/path",
            "chrome-extension://user@extension",
            "chrome-extension://extension:1234",
            "chrome-extension://extension?query",
            "https://safari-web-extension.example",
            "safari-web-extension://extension/path",
            "safari-web-extension://user@extension",
            "safari-web-extension://extension:1234",
            "safari-web-extension://extension?query",
            "safari-web-extension://extension#fragment",
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("OPTIONS")
                        .uri(path)
                        .header(header::ORIGIN, origin)
                        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let headers = response.headers();
            let allowed = origin == "https://allowed.example";
            assert_eq!(
                headers.contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN),
                allowed,
                "{origin}"
            );
            assert_eq!(
                headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
                allowed,
                "{origin}"
            );
        }
    }
}

#[tokio::test]
async fn nzbget_extension_origin_does_not_replace_api_key_authentication() {
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        api_key_cache("read-key", CallerScope::Read),
    )
    .layer(cors_layer(&security, "").unwrap());
    for origin in RPC_EXTENSION_ORIGINS {
        for (auth, method, expected) in [
            (None, "status", StatusCode::UNAUTHORIZED),
            (
                Some(basic_auth("invalid-key")),
                "status",
                StatusCode::UNAUTHORIZED,
            ),
            (
                Some(basic_auth("read-key")),
                "append",
                StatusCode::FORBIDDEN,
            ),
        ] {
            let mut request = Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::ORIGIN, origin)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::COOKIE, "weaver_session=browser-session-token");
            if let Some(auth) = auth {
                request = request.header(header::AUTHORIZATION, auth);
            }
            let response = app
                .clone()
                .oneshot(
                    request
                        .body(Body::from(
                            serde_json::json!({"method": method, "params": []}).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
            assert!(
                response
                    .headers()
                    .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            );
            assert!(
                !response
                    .headers()
                    .contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
            );
        }
    }
}

#[tokio::test]
async fn nzbget_version_uses_jsonrpc_11_envelope_and_echoes_id() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "version",
            "params": [],
            "id": "arr-version"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["version"], "1.1");
    assert_eq!(payload["id"], "arr-version");
    assert_eq!(payload["result"], "16.0-weaver");
}

#[tokio::test]
async fn nzbget_unknown_method_returns_nzbget_error_envelope() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "sysinfo",
            "params": [],
            "id": 12
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["version"], "1.1");
    assert_eq!(payload["id"], 12);
    assert_eq!(payload["error"]["name"], "JSONRPCError");
    assert_eq!(payload["error"]["code"], 1);
}

#[tokio::test]
async fn nzbget_rbac_allows_read_keys_and_rejects_read_key_mutations() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        api_key_cache("read-key", CallerScope::Read),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "status",
            "params": [],
            "id": "read-ok"
        }),
        "Bearer read-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(payload.get("result").is_some());

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [],
            "id": "read-denied"
        }),
        "Bearer read-key",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(payload["error"]["code"], 401);
}

#[tokio::test]
async fn nzbget_auth_accepts_basic_password_as_persistent_api_key() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "version",
            "params": [],
            "id": "basic"
        }),
        &basic_auth("session-token"),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], "16.0-weaver");
}

#[tokio::test]
async fn base_url_root_callbacks_accept_only_live_script_tokens() {
    use weaver_server_core::post_processing::model::ScriptEventLabel;
    use weaver_server_core::post_processing::runner::RunIdentity;
    let db = Database::open_in_memory().unwrap();
    db.set_script_api_url("http://127.0.0.1:6789/weaver/graphql");
    let mut identity = RunIdentity {
        run_id: "callback-run".into(),
        instance_id: "callback-instance".into(),
        ..Default::default()
    };
    let run = db.open_script_run(
        &mut identity,
        Some(7),
        &ScriptEventLabel::PostProcessing,
        None,
        false,
    );
    let token = identity.token.unwrap();
    let app = nzbget_test_router_with_base_url(
        db,
        test_scheduler_handle(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
        "/weaver",
    );
    for prefix in ["", "/weaver"] {
        for request in [
            json_post(
                &format!("{prefix}/jsonrpc"),
                Some(&basic_auth(&token)),
                "version",
            ),
            xml_post(
                &format!("{prefix}/xmlrpc"),
                Some(&basic_auth(&token)),
                "version",
            ),
        ] {
            assert_eq!(
                app.clone().oneshot(request).await.unwrap().status(),
                StatusCode::OK
            );
        }
    }
    for credential in ["control-key", "session-token", "browser-session-token"] {
        let response = app
            .clone()
            .oneshot(json_post(
                "/jsonrpc",
                Some(&basic_auth(credential)),
                "version",
            ))
            .await
            .unwrap();
        assert!(
            !response.status().is_success(),
            "root alias accepted {credential}"
        );
    }
    assert_eq!(
        app.clone()
            .oneshot(json_post(
                "/weaver/jsonrpc",
                Some(&basic_auth("control-key")),
                "version"
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    drop(run);
    assert_eq!(
        app.oneshot(json_post("/jsonrpc", Some(&basic_auth(&token)), "version"))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn nzbget_takes_a_running_scripts_token_as_its_control_password() {
    use weaver_server_core::post_processing::model::ScriptEventLabel;
    use weaver_server_core::post_processing::runner::RunIdentity;

    let db = Database::open_in_memory().unwrap();
    db.set_script_api_url("http://127.0.0.1:6789/graphql");
    let mut identity = RunIdentity {
        run_id: "run-1".into(),
        instance_id: "instance-1".into(),
        ..Default::default()
    };
    let run = db.open_script_run(
        &mut identity,
        Some(7),
        &ScriptEventLabel::PostProcessing,
        None,
        false,
    );
    let token = identity.token.clone().unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );
    let writelog = serde_json::json!({
        "method": "writelog",
        "params": ["INFO", "from the script"],
        "id": "script"
    });

    // While the run lasts its token is a control credential, sent the way a
    // script told NZBOP_ControlPassword sends it.
    let (status, payload) = post_nzbget(app.clone(), writelog.clone(), &basic_auth(&token)).await;
    assert_eq!(status, StatusCode::OK, "{payload}");
    assert_eq!(payload["result"], true);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/weaver:{token}/jsonrpc"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(writelog.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    // It controls the queue without gaining feed credentials or admin access,
    // through either supported RPC encoding.
    for method in ["loadextensions", "viewfeed", "previewfeed", "fetchfeeds"] {
        let (status, _) = post_nzbget(
            app.clone(),
            serde_json::json!({"method": method, "params": [], "id": "forbidden"}),
            &basic_auth(&token),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method}");
        let response = app.clone().oneshot(
            Request::builder().method("POST").uri("/xmlrpc")
                .header(header::AUTHORIZATION, basic_auth(&token))
                .header(header::CONTENT_TYPE, "text/xml")
                .body(Body::from(format!("<?xml version=\"1.0\"?><methodCall><methodName>{method}</methodName><params/></methodCall>")))
                .unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{method}");
    }

    // Once the run has ended the token opens nothing.
    drop(run);
    let (status, payload) = post_nzbget(app, writelog, &basic_auth(&token)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(payload["error"]["code"], 401);
}

#[tokio::test]
async fn nzbget_auth_rejects_missing_and_invalid_basic_auth() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );
    let request = serde_json::json!({
        "method": "version",
        "params": [],
        "id": "auth"
    });

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let (status, payload) = post_nzbget(app, request, "Basic not-base64").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(payload["error"]["code"], 401);
}

#[tokio::test]
async fn nzbget_invalid_auth_returns_without_polling_the_body() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );
    let (_writer, reader) = tokio::io::duplex(1);
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Basic not-base64")
                .body(Body::from_stream(tokio_util::io::ReaderStream::new(reader)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn nzbget_rpc_body_limit_is_exactly_32_mib() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );
    let rpc = serde_json::json!({"method": "version", "params": [], "id": "limit"})
        .to_string()
        .into_bytes();

    let mut accepted = rpc.clone();
    accepted.resize(routes::NZBGET_RPC_BODY_LIMIT_BYTES, b' ');
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer session-token")
                .body(Body::from(accepted))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let mut oversized = rpc;
    oversized.resize(routes::NZBGET_RPC_BODY_LIMIT_BYTES + 1, b' ');
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer session-token")
                .body(Body::from(oversized))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn nzbget_append_accepts_arr_v16_base64_payload_and_preserves_drone() {
    use base64::Engine as _;

    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let nzb_b64 = base64::engine::general_purpose::STANDARD
        .encode(minimal_nzb("Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR"));

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR.nzb",
                nzb_b64,
                "tv",
                50,
                false,
                false,
                "",
                0,
                "all",
                ["drone", "sonarrdroneid"]
            ],
            "id": "append"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(payload["result"].as_u64().unwrap() >= 10_000);

    let jobs = handle.list_jobs();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].category.as_deref(), Some("tv"));
    assert!(jobs[0].metadata.iter().any(|(key, value)| {
        key == weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY && value == "sonarrdroneid"
    }));
    assert!(
        jobs[0].metadata.iter().any(|(key, value)| key
            == weaver_server_api::PRIORITY_ATTRIBUTE_KEY
            && value == "HIGH")
    );
}

#[tokio::test]
async fn nzbget_append_refuses_parameters_past_the_attribute_bounds_whole() {
    use base64::Engine as _;
    use weaver_server_core::history::attributes::MAX_ATTRIBUTES;

    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let nzb_b64 = base64::engine::general_purpose::STANDARD.encode(minimal_nzb("Bounded.Release"));
    // The facade adds priority and the dupe mode; with these the list is
    // one past the bound.
    let parameters = (0..MAX_ATTRIBUTES - 1)
        .flat_map(|at| [format!("param{at}"), "x".to_string()])
        .collect::<Vec<_>>();
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "Bounded.Release.nzb",
                nzb_b64,
                "tv",
                0,
                false,
                false,
                "",
                0,
                "all",
                parameters
            ],
            "id": "append"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2, "{payload}");
    assert!(
        payload["error"]["message"]
            .as_str()
            .unwrap()
            .contains("at most 256 attributes"),
        "{payload}"
    );
    assert!(handle.list_jobs().is_empty());
}

#[tokio::test]
async fn nzbget_append_takes_a_script_switch_as_a_plain_parameter_and_still_runs_instances() {
    use base64::Engine as _;
    use weaver_server_core::post_processing::instances::{InstanceTrigger, ScriptInstanceDraft};
    use weaver_server_core::post_processing::model::{ScriptEventLabel, ScriptName};

    let db = Database::open_in_memory().unwrap();
    let tidy = db
        .create_script_instance(ScriptInstanceDraft {
            categories: vec!["tv".into()],
            ..ScriptInstanceDraft::new(
                ScriptName::new("tidy.sh").unwrap(),
                InstanceTrigger::PostProcessing,
            )
        })
        .unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db.clone(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let nzb_b64 = base64::engine::general_purpose::STANDARD.encode(minimal_nzb("Switch.Release"));

    // A client that once picked scripts per download sends `<name>:=no`.
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "Switch.Release.nzb",
                nzb_b64,
                "tv",
                0,
                false,
                false,
                "",
                0,
                "all",
                ["tidy.sh:", "no"]
            ],
            "id": "append"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(payload["result"].as_u64().unwrap() >= 10_000);
    let jobs = handle.list_jobs();
    assert_eq!(jobs.len(), 1);
    // Kept as the parameter it was sent as, and nothing more.
    assert!(
        jobs[0]
            .metadata
            .iter()
            .any(|(key, value)| key == "tidy.sh:" && value == "no")
    );
    assert!(
        jobs[0]
            .metadata
            .iter()
            .all(|(key, _)| !key.contains("script_override")),
        "{:?}",
        jobs[0].metadata
    );
    // What runs for the download is still its category's instances.
    assert_eq!(
        db.script_instances_for(&ScriptEventLabel::PostProcessing, Some("tv"))
            .unwrap()
            .into_iter()
            .map(|instance| instance.id)
            .collect::<Vec<_>>(),
        [tidy.id]
    );
}

#[tokio::test]
async fn nzbget_append_accepts_base64_payload_with_embedded_whitespace() {
    use base64::Engine as _;

    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let encoded =
        base64::engine::general_purpose::STANDARD.encode(minimal_nzb("Whitespace.Wrapped.Release"));
    // Base64 is canonically line-wrapped, and some clients pad with stray
    // spaces; with XML-RPC's `trim_text` disabled, that whitespace now
    // reaches the facade verbatim. It must be stripped at the byte level
    // before decoding rather than rejected as invalid base64.
    let wrapped = encoded
        .as_bytes()
        .chunks(16)
        .map(|chunk| String::from_utf8_lossy(chunk).into_owned())
        .collect::<Vec<_>>()
        .join("\n ");

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "Whitespace.Wrapped.Release.nzb",
                wrapped,
                "tv",
                0,
                false,
                false,
                "",
                0,
                "all",
                []
            ],
            "id": "append-whitespace"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(payload["result"].as_u64().unwrap() >= 10_000);
    assert_eq!(handle.list_jobs().len(), 1);
}

fn tv_category_config() -> SharedConfig {
    let config = test_config();
    config
        .try_write()
        .unwrap()
        .categories
        .push(weaver_server_core::categories::CategoryConfig {
            share_dest: None,
            incomplete: Default::default(),
            content_layout: None,
            upload_cap: Default::default(),
            unpack: None,
            seeding: None,
            torrent_route: false,
            id: 1,
            name: "TV".into(),
            dest_dir: None,
            aliases: "sonarr, tv-*".into(),
        });
    config
}

async fn append_with_category(app: Router, release: &str, category: &str) -> u64 {
    use base64::Engine as _;

    let nzb_b64 = base64::engine::general_purpose::STANDARD.encode(minimal_nzb(release));
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                format!("{release}.nzb"),
                nzb_b64,
                category,
                0,
                false,
                false,
                "",
                0,
                "all",
                ["drone", release]
            ],
            "id": "append-category"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{payload}");
    payload["result"].as_u64().unwrap()
}

async fn rpc_result(app: Router, method: &str, params: serde_json::Value) -> serde_json::Value {
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({ "method": method, "params": params, "id": method }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{payload}");
    assert!(payload.get("error").is_none(), "{payload}");
    payload["result"].clone()
}

fn category_of(entries: &serde_json::Value, id: u64) -> String {
    entries
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["NZBID"] == id)
        .unwrap_or_else(|| panic!("{id} missing from {entries}"))["Category"]
        .as_str()
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn nzbget_append_echoes_submitted_category_while_routing_by_the_configured_one() {
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        tv_category_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // Each spelling an *arr app may be configured with: a case variant of the
    // configured name, a literal alias, a glob alias, and the name itself.
    let mut submitted = Vec::new();
    for (release, category) in [
        ("Lower.Case", "tv"),
        ("Mixed.Case", "Tv"),
        ("Literal.Alias", "sonarr"),
        ("Glob.Alias", "tv-uhd"),
        ("Exact.Name", "TV"),
    ] {
        let id = append_with_category(app.clone(), release, category).await;
        submitted.push((id, category));
    }

    // Routing, output folders and scripts keep using the configured category.
    for job in handle.list_jobs() {
        assert_eq!(job.category.as_deref(), Some("TV"), "{}", job.name);
    }
    // The client sees exactly the string it sent, which is what its
    // case-sensitive queue filter compares against.
    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    for (id, category) in &submitted {
        assert_eq!(category_of(&groups, *id), *category);
    }
    // The label stays internal: it is not one of the job's parameters.
    for group in groups.as_array().unwrap() {
        for parameter in group["Parameters"].as_array().unwrap() {
            assert!(
                !parameter["Name"].as_str().unwrap().contains("weaver."),
                "{parameter}"
            );
        }
    }
}

#[tokio::test]
async fn nzbget_category_echo_survives_into_history_and_follows_group_set_category() {
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let app = nzbget_test_router(
        db,
        handle.clone(),
        tv_category_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let recategorised = append_with_category(app.clone(), "Recategorised", "Movies").await;
    let archived = append_with_category(app.clone(), "Archived", "tv").await;

    // GroupSetCategory resolves like append and echoes the new string.
    assert_eq!(
        rpc_result(
            app.clone(),
            "editqueue",
            serde_json::json!(["GroupSetCategory", 0, "sonarr", recategorised]),
        )
        .await,
        true
    );
    let job = handle
        .list_jobs()
        .into_iter()
        .find(|job| job.job_id.0 == recategorised)
        .unwrap();
    assert_eq!(job.category.as_deref(), Some("TV"));
    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    assert_eq!(category_of(&groups, recategorised), "sonarr");

    let mut events = handle.subscribe_events();
    // The history row carries the label the job was submitted with.
    assert_eq!(
        rpc_result(
            app.clone(),
            "editqueue",
            serde_json::json!(["GroupDelete", 0, "", archived]),
        )
        .await,
        true
    );
    wait_for_cancelled(&mut events, JobId(archived)).await;
    let history = rpc_result(app.clone(), "history", serde_json::json!([])).await;
    assert_eq!(category_of(&history, archived), "tv");
}

#[tokio::test]
async fn nzbget_category_label_yields_once_the_job_is_recategorised_elsewhere() {
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        tv_category_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let id = append_with_category(app.clone(), "Moved.Elsewhere", "tv").await;

    // A recategorisation from the web UI changes the category but not the
    // facade's label; the label must not keep claiming the old category.
    handle
        .update_job(
            weaver_server_core::JobId(id),
            weaver_server_core::JobUpdate {
                category: weaver_server_core::FieldUpdate::Set("Movies".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let groups = rpc_result(app, "listgroups", serde_json::json!([])).await;
    assert_eq!(category_of(&groups, id), "Movies");
}

#[tokio::test]
async fn nzbget_append_rejects_unsafe_category_before_queuing() {
    use base64::Engine as _;

    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let nzb_b64 =
        base64::engine::general_purpose::STANDARD.encode(minimal_nzb("Unsafe.Category.Release"));

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "Unsafe.Category.Release.nzb",
                nzb_b64,
                "../../outside",
                0,
                false,
                false,
                "",
                0,
                "all",
                []
            ],
            "id": "append-unsafe-category"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);
    assert!(handle.list_jobs().is_empty());
}

#[tokio::test]
async fn nzbget_append_rejection_returns_zero_for_invalid_nzb() {
    use base64::Engine as _;

    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let invalid_nzb_b64 = base64::engine::general_purpose::STANDARD.encode("not an nzb");

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "Invalid.Release.nzb",
                invalid_nzb_b64,
                "tv",
                0,
                false,
                false,
                "",
                0,
                "all",
                ["drone", "invalid-release"]
            ],
            "id": "append-invalid"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], 0);
    assert!(handle.list_jobs().is_empty());
}

#[tokio::test]
async fn nzbget_append_add_paused_is_initially_paused() {
    use base64::Engine as _;

    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let nzb_b64 = base64::engine::general_purpose::STANDARD.encode(minimal_nzb("Paused.Release"));

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "append",
            "params": [
                "Paused.Release.nzb",
                nzb_b64,
                "tv",
                0,
                false,
                true,
                "",
                0,
                "all",
                ["drone", "paused-release"]
            ],
            "id": "append-paused"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(payload["result"].as_u64().unwrap() >= 10_000);
    let jobs = handle.list_jobs();
    assert_eq!(jobs[0].status, JobStatus::Paused);
    assert_eq!(
        jobs[0].download_state,
        weaver_server_core::DownloadState::Queued
    );
    assert_eq!(jobs[0].run_state, weaver_server_core::RunState::Paused);

    let (status, groups_payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "listgroups",
            "params": [],
            "id": "listgroups-paused"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(groups_payload["result"][0]["Status"], "PAUSED");
}

// Routes fetches the way WEAVER_RSS_ALLOW_PRIVATE_NETWORK=false does: no
// private destination is reached.
fn refuse_private_destinations(handle: &SchedulerHandle, db: &Database) {
    let runtime = weaver_server_core::proxies::ProxyRuntime::new(
        db.clone(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime.set_allow_private_network(false);
    handle.set_proxy_runtime(runtime);
}

#[tokio::test]
async fn nzbget_append_rejects_private_url_payloads_for_a_manager_shape() {
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    refuse_private_destinations(&handle, &db);
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": [
                "",
                "http://127.0.0.1:9/download.nzb",
                "Software",
                0,
                false,
                false,
                "",
                0,
                "all",
                ["drone", "downloadid"]
            ],
            "id": "append-url"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);
    assert!(
        payload["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not allowed")
    );
    assert!(handle.list_jobs().is_empty());
}

#[tokio::test(start_paused = true)]
async fn nzbget_status_and_listgroups_support_sonarr_progress_queries() {
    let job = nzbget_test_job(
        42,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        6_000_000_000,
        1_500_000_000,
        vec![
            (
                weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                "drone-progress".to_string(),
            ),
            (
                weaver_server_api::PRIORITY_ATTRIBUTE_KEY.to_string(),
                "HIGH".to_string(),
            ),
            (
                weaver_server_core::ingest::ORIGINAL_TITLE_METADATA_KEY.to_string(),
                "Silver.Horizon.S05E01.720p.BluRay.DD5.1.x264-WVR".to_string(),
            ),
            ("drone".to_string(), "spoofed-drone".to_string()),
        ],
    );
    let metrics = PipelineMetrics::new();
    let (event_tx, _) = broadcast::channel(1);
    let shared_state = SharedPipelineState::new(metrics.clone(), vec![job]);
    shared_state.refresh_metrics_snapshot(tokio::time::Instant::now().into_std());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    shared_state.record_wire_bytes(1_048_576);
    shared_state.refresh_metrics_snapshot(tokio::time::Instant::now().into_std());
    let handle = TestQueue::new(event_tx, shared_state);
    let config = test_config();
    config
        .write()
        .await
        .servers
        .push(weaver_server_core::servers::ServerConfig {
            id: 7,
            host: "news.example.com".into(),
            port: 563,
            tls: true,
            username: None,
            password: None,
            connections: 8,
            active: true,
            supports_pipelining: false,
            pipelining_depth: None,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: 0,
            download_quota: Default::default(),
            tls_ca_cert: None,
            tls_name_mismatch_certificate_der: None,
            posting_allowed: false,
        });
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        config,
        ApiKeyCache::default(),
    );

    let (status, status_payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "status",
            "params": [],
            "id": "status"
        }),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(status_payload["result"]["RemainingSizeHi"], 1);
    assert_eq!(status_payload["result"]["DownloadPaused"], false);
    assert!(
        status_payload["result"]["DownloadRate"].as_u64().unwrap() > 0,
        "status should use the speed-bearing metrics snapshot"
    );
    // FreeDiskSpaceMB must stay numeric after moving the disk_space() lookup
    // off the config-lock critical section and behind the TTL cache — a
    // missing/unreadable complete_dir degrades to 0, never a null or error.
    assert!(status_payload["result"]["FreeDiskSpaceMB"].is_u64());
    assert_eq!(
        status_payload["result"]["NewsServers"],
        serde_json::json!([{"ID": 7, "Active": true}])
    );

    let auth = basic_auth("session-token");
    let (xml_status, xml_body) = post_nzbget_xmlrpc(
        app.clone(),
        "<methodCall><methodName>status</methodName></methodCall>",
        &auth,
    )
    .await;
    assert_eq!(xml_status, StatusCode::OK);
    assert!(xml_body.contains("<name>NewsServers</name><value><array><data>"));
    assert!(xml_body.contains("<name>Active</name><value><boolean>1</boolean></value>"));
    assert!(xml_body.contains("<name>ID</name><value><i4>7</i4></value>"));

    let (status, groups_payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "listgroups",
            "params": [],
            "id": "listgroups"
        }),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let group = &groups_payload["result"][0];
    assert_eq!(group["NZBID"], 42);
    assert_eq!(
        group["NZBName"],
        "Silver.Horizon.S05E01.720p.BluRay.DD5.1.x264-WVR"
    );
    assert_eq!(group["FileSizeHi"], 1);
    assert_eq!(group["RemainingSizeHi"], 1);
    assert_eq!(group["PausedSizeLo"], 0);
    assert_eq!(group["ActiveDownloads"], 1);
    assert_eq!(group["Status"], "DOWNLOADING");
    assert_eq!(group["FileCount"], 2);
    assert_eq!(group["RemainingFileCount"], 1);
    assert_eq!(group["RemainingParCount"], 1);
    let parameters = group["Parameters"].as_array().unwrap();
    let drone_parameters = parameters
        .iter()
        .filter(|parameter| parameter["Name"] == "drone")
        .collect::<Vec<_>>();
    assert_eq!(drone_parameters.len(), 1);
    assert_eq!(drone_parameters[0]["Value"], "drone-progress");
}

#[tokio::test]
async fn nzbget_listgroups_reports_a_started_download_with_no_live_lane_as_downloading() {
    // A started download that holds no lane, decode or result at this instant
    // (between retries, between lanes, or wedged) lists with its download phase
    // gone and no rate, but it has started: it is DOWNLOADING, never QUEUED.
    let job = nzbget_test_job(
        97,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        5_174_000_000,
        815_000_000,
        vec![],
    );
    assert!(job.phase_progress.is_empty());
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        scheduler_handle_with_jobs(vec![job]).await,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    let group = &groups[0];
    assert_eq!(group["NZBID"], 97);
    assert_eq!(group["Status"], "DOWNLOADING");
    assert_eq!(group["ActiveDownloads"], 1);

    let status = rpc_result(app, "status", serde_json::json!([])).await;
    assert_eq!(status["ServerStandBy"], false);
}

#[tokio::test(start_paused = true)]
async fn nzbget_status_clamps_download_rate_to_arr_int() {
    let metrics = PipelineMetrics::new();
    let (event_tx, _) = broadcast::channel(1);
    let shared_state = SharedPipelineState::new(metrics.clone(), vec![]);
    shared_state.refresh_metrics_snapshot(tokio::time::Instant::now().into_std());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    // Far past i32::MAX per second however long this runner takes between
    // samples or since the router started: both rates divide by elapsed time.
    shared_state.record_wire_bytes(1 << 60);
    shared_state.refresh_metrics_snapshot(tokio::time::Instant::now().into_std());
    assert!(shared_state.metrics_snapshot().current_download_speed > i32::MAX as u64);
    let handle = TestQueue::new(event_tx, shared_state);
    let config = test_config();
    {
        let mut config_write = config.write().await;
        config_write.bandwidth.download_bps = Some((i32::MAX as u64) * 4);
    }
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        config,
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "status",
            "params": [],
            "id": "status-clamp"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"]["DownloadRate"], i32::MAX);
    assert_eq!(payload["result"]["AverageDownloadRate"], i32::MAX);
    assert_eq!(payload["result"]["DownloadLimit"], i32::MAX);
}

#[tokio::test]
async fn nzbget_history_returns_arr_status_fields_and_drone_parameter() {
    let db = Database::open_in_memory().unwrap();
    let metadata = std::sync::Arc::<[(String, String)]>::from(vec![
        (
            weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
            "drone-history".to_string(),
        ),
        ("nzbget.dupe_key".to_string(), "book-request-42".to_string()),
        ("nzbget.dupe_score".to_string(), "-17".to_string()),
        ("nzbget.dupe_mode".to_string(), "FORCE".to_string()),
        (
            weaver_server_core::ingest::ORIGINAL_TITLE_METADATA_KEY.to_string(),
            "Complete.Release.S01E01.1080p.WEB-DL".to_string(),
        ),
    ]);
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 100,
        job_hash: None,
        name: "Complete.Release".into(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".into()),
        output_dir: Some("/downloads/tv/Complete.Release".into()),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata,
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 101,
        job_hash: None,
        name: "Failed.Release".into(),
        status: HistoryStatus::Failed,
        failure_cause: Some(
            weaver_server_core::jobs::job_failure::JobFailureCode::MissingArticles.into(),
        ),
        error_message: Some("article failures".into()),
        total_bytes: 456,
        downloaded_bytes: 100,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 356,
        health: 100,
        category: Some("tv".into()),
        output_dir: Some("/downloads/tv/Failed.Release".into()),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_200,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "history",
            "params": [],
            "id": "history"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let items = payload["result"].as_array().unwrap();
    let complete = items.iter().find(|item| item["ID"] == 100).unwrap();
    let failed = items.iter().find(|item| item["ID"] == 101).unwrap();
    assert_eq!(complete["NZBName"], "Complete.Release.S01E01.1080p.WEB-DL");
    assert_eq!(complete["ParStatus"], "SUCCESS");
    assert_eq!(complete["UnpackStatus"], "SUCCESS");
    assert_eq!(complete["Parameters"][0]["Name"], "drone");
    assert_eq!(complete["Parameters"][0]["Value"], "drone-history");
    assert_eq!(complete["DupeKey"], "book-request-42");
    assert_eq!(complete["DupeScore"], -17);
    assert_eq!(complete["DupeMode"], "FORCE");
    assert_eq!(failed["DupeKey"], "");
    assert_eq!(failed["DupeScore"], 0);
    assert_eq!(failed["DupeMode"], "SCORE");
    // A row with no kept failure kind is read from its error text: missing
    // articles at low health are a health failure, with no stage claim.
    assert_eq!(failed["ParStatus"], "NONE");
    assert_eq!(failed["Status"], "DELETED/HEALTH");
    assert_eq!(failed["DeleteStatus"], "HEALTH");
    assert_eq!(failed["Message"], "article failures");
}

// An RSS job's item link and id are Parameters for an admin key only,
// opened; a read key's history lists neither, and no caller is given the
// sealed text.
#[tokio::test]
async fn nzbget_history_gives_an_rss_link_to_an_admin_key_only() {
    use weaver_server_core::persistence::encryption::{EncryptionKey, seal_value};

    const LINK: &str = "https://tracker.invalid/dl/1?passkey=f00d";
    let key = EncryptionKey::generate();
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(key.clone());
    let metadata = std::sync::Arc::<[(String, String)]>::from([
        (
            weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
            "drone-rss".to_string(),
        ),
        ("rss.item_id".to_string(), seal_value(&key, LINK).unwrap()),
        ("rss.item_url".to_string(), seal_value(&key, LINK).unwrap()),
        ("rss.feed_name".to_string(), "feed".to_string()),
    ]);
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 100,
        job_hash: None,
        name: "Linked.Release".into(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata,
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        api_key_cache("read-key", CallerScope::Read),
    );
    let parameters = |payload: serde_json::Value| {
        let text = payload.to_string();
        assert!(!text.contains("enc:v1:"), "{text}");
        payload["result"][0]["Parameters"]
            .as_array()
            .unwrap()
            .iter()
            .map(|parameter| {
                (
                    parameter["Name"].as_str().unwrap().to_owned(),
                    parameter["Value"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    let history = serde_json::json!({ "method": "history", "params": [], "id": "history" });
    // Twice as an admin: the second answer comes from the facade's cache.
    for _ in 0..2 {
        let (status, payload) =
            post_nzbget(app.clone(), history.clone(), "Bearer session-token").await;
        assert_eq!(status, StatusCode::OK);
        let shown = parameters(payload);
        assert!(
            shown.contains(&("rss.item_id".to_owned(), LINK.to_owned())),
            "{shown:?}"
        );
        assert!(
            shown.contains(&("rss.item_url".to_owned(), LINK.to_owned())),
            "{shown:?}"
        );
        assert!(
            shown.contains(&("drone".to_owned(), "drone-rss".to_owned())),
            "{shown:?}"
        );
    }
    let (status, payload) = post_nzbget(app, history, "Bearer read-key").await;
    assert_eq!(status, StatusCode::OK);
    let shown = parameters(payload);
    assert!(
        shown
            .iter()
            .all(|(name, _)| !name.starts_with("rss.item_") || name == "rss.item_title"),
        "{shown:?}"
    );
    assert!(
        shown.contains(&("rss.feed_name".to_owned(), "feed".to_owned())),
        "{shown:?}"
    );
}

#[tokio::test]
async fn nzbget_history_reports_the_folder_named_after_the_original_title() {
    let original = "Copper.Meadow.S11E42-E43.720p.HDTV.x264-GRP";
    let metadata = vec![(
        weaver_server_core::ingest::ORIGINAL_TITLE_METADATA_KEY.to_string(),
        original.to_string(),
    )];
    let display = weaver_server_core::ingest::derive_release_name(Some(original), None);
    let folder = weaver_server_core::ingest::completed_folder_name(&display, &metadata);
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 110,
        job_hash: None,
        name: display.clone(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".into()),
        output_dir: Some(format!("/downloads/tv/{folder}")),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata: metadata.as_slice().into(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "history", "params": [], "id": "history"}),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let item = payload["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["ID"] == 110)
        .unwrap();
    assert_ne!(display, original);
    for field in ["DestDir", "FinalDir"] {
        let reported = item[field].as_str().unwrap();
        assert!(
            reported.ends_with(&format!("/{original}")),
            "{field} = {reported}"
        );
    }
}

#[tokio::test]
async fn nzbget_history_includes_terminal_memory_items_missing_from_db() {
    let job = nzbget_test_job(
        202,
        JobStatus::Complete,
        weaver_server_core::DownloadState::Complete,
        123,
        123,
        vec![
            (
                weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                "drone-terminal-memory".to_string(),
            ),
            ("nzbget.dupe_key".to_string(), "book-request-43".to_string()),
            ("nzbget.dupe_score".to_string(), "23".to_string()),
            ("nzbget.dupe_mode".to_string(), "ALL".to_string()),
        ],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, groups_payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "listgroups",
            "params": [],
            "id": "listgroups-terminal"
        }),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(groups_payload["result"].as_array().unwrap().is_empty());

    let (status, history_payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "history",
            "params": [],
            "id": "history-terminal"
        }),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = history_payload["result"].as_array().unwrap();
    let item = items.iter().find(|item| item["ID"] == 202).unwrap();
    assert_eq!(item["ParStatus"], "SUCCESS");
    assert_eq!(item["Parameters"][0]["Name"], "drone");
    assert_eq!(item["Parameters"][0]["Value"], "drone-terminal-memory");
    assert_eq!(item["DupeKey"], "book-request-43");
    assert_eq!(item["DupeScore"], 23);
    assert_eq!(item["DupeMode"], "ALL");
}

#[tokio::test]
async fn nzbget_history_prefers_persisted_rows_over_terminal_duplicates() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        202,
        HistoryStatus::Complete,
        1_700_000_300,
        Some(drone_metadata("drone-db-duplicate")),
    ))
    .unwrap();
    db.insert_job_history(&nzbget_history_row(
        203,
        HistoryStatus::Complete,
        1_700_000_400,
        Some(drone_metadata("drone-db-newer")),
    ))
    .unwrap();
    let job = nzbget_test_job(
        202,
        JobStatus::Complete,
        weaver_server_core::DownloadState::Complete,
        123,
        123,
        vec![(
            weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
            "drone-terminal-memory".to_string(),
        )],
    );
    let app = nzbget_test_router(
        db,
        scheduler_handle_with_jobs(vec![job]).await,
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, history_payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "history",
            "params": [],
            "id": "history-terminal-first"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let items = history_payload["result"].as_array().unwrap();
    let item = items.iter().find(|item| item["ID"] == 202).unwrap();
    assert_eq!(
        items.iter().filter(|item| item["ID"] == 202).count(),
        1,
        "persisted and terminal entries must be deduplicated"
    );
    assert_eq!(item["Parameters"][0]["Value"], "drone-db-duplicate");
    assert_eq!(item["HistoryTime"], 1_700_000_300);
    assert!(items.iter().any(|item| item["ID"] == 203));
}

#[tokio::test]
async fn nzbget_history_maps_cancelled_db_rows_to_manual_delete() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        301,
        HistoryStatus::Cancelled,
        1_700_000_500,
        Some(drone_metadata("drone-cancelled")),
    ))
    .unwrap();
    let terminal = nzbget_test_job(
        301,
        JobStatus::Failed {
            error: weaver_server_core::jobs::job_failure::JobFailure::unclassified(
                "runtime failure",
            ),
        },
        weaver_server_core::DownloadState::Failed,
        123,
        123,
        vec![(
            weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
            "drone-terminal-failed".to_string(),
        )],
    );
    let app = nzbget_test_router(
        db,
        scheduler_handle_with_jobs(vec![terminal]).await,
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, history_payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "history",
            "params": [],
            "id": "history-cancelled"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let items = history_payload["result"].as_array().unwrap();
    let item = items.iter().find(|item| item["ID"] == 301).unwrap();
    assert_eq!(item["DeleteStatus"], "MANUAL");
    assert_eq!(item["ParStatus"], "NONE");
    assert_eq!(item["UnpackStatus"], "NONE");
    assert_eq!(item["MoveStatus"], "NONE");
    assert_eq!(item["ScriptStatus"], "NONE");
    assert_eq!(item["MarkStatus"], "NONE");
    assert_eq!(item["Parameters"][0]["Value"], "drone-cancelled");
    assert_eq!(item["HistoryTime"], 1_700_000_500);
}

fn nzbget_script_result(
    instance_name: Option<&str>,
    event: weaver_server_core::post_processing::model::ScriptEventLabel,
    background: bool,
    status: weaver_server_core::post_processing::model::ScriptStatus,
) -> weaver_server_core::post_processing::model::ScriptResult {
    use weaver_server_core::post_processing::model::{ScriptAdapter, ScriptName, ScriptResult};
    ScriptResult {
        script: ScriptName::new("hook.sh").unwrap(),
        instance_id: instance_name.map(|_| "instance".to_string()),
        instance_name: instance_name.map(str::to_string),
        event,
        output_id: None,
        background,
        adapter: ScriptAdapter::Nzbget,
        status,
        exit_code: Some(0),
        duration_ms: 1,
        output_tail: String::new(),
        output_truncated: false,
        error_message: None,
        finished_at_epoch_ms: 1,
        confinement: Default::default(),
    }
}

#[tokio::test]
async fn nzbget_history_script_status_counts_only_blocking_post_processing() {
    use weaver_server_core::post_processing::model::{
        PostProcessingSummary, QueueEvent, ScriptEventLabel, ScriptStatus,
    };
    let db = Database::open_in_memory().unwrap();
    let jobs: [(u64, Vec<_>); 6] = [
        (
            501,
            vec![
                nzbget_script_result(
                    Some("Tidy up"),
                    ScriptEventLabel::PostProcessing,
                    false,
                    ScriptStatus::Succeeded,
                ),
                nzbget_script_result(
                    Some("Notify"),
                    ScriptEventLabel::PostProcessing,
                    true,
                    ScriptStatus::Failed,
                ),
            ],
        ),
        (
            502,
            vec![nzbget_script_result(
                None,
                ScriptEventLabel::PostProcessing,
                false,
                ScriptStatus::Failed,
            )],
        ),
        (
            503,
            vec![nzbget_script_result(
                Some("On add"),
                ScriptEventLabel::Queue(QueueEvent::NzbAdded),
                false,
                ScriptStatus::Failed,
            )],
        ),
        (504, vec![]),
        (
            505,
            vec![
                nzbget_script_result(
                    Some("Tidy up"),
                    ScriptEventLabel::PostProcessing,
                    false,
                    ScriptStatus::Succeeded,
                ),
                nzbget_script_result(
                    Some("Notify"),
                    ScriptEventLabel::PostProcessing,
                    false,
                    ScriptStatus::Warning,
                ),
            ],
        ),
        (
            506,
            vec![nzbget_script_result(
                Some("Tidy up"),
                ScriptEventLabel::PostProcessing,
                false,
                ScriptStatus::Skipped,
            )],
        ),
    ];
    for (job_id, results) in &jobs {
        db.insert_job_history(&nzbget_history_row(
            *job_id,
            HistoryStatus::Complete,
            1_700_000_000 + *job_id as i64,
            None,
        ))
        .unwrap();
        if !results.is_empty() {
            db.save_job_post_processing_results(*job_id, PostProcessingSummary::Succeeded, results)
                .unwrap();
        }
    }
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "history", "params": [], "id": "history-scripts"}),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let items = payload["result"].as_array().unwrap();
    let item = |id: u64| items.iter().find(|item| item["ID"] == id).unwrap();
    // The list holds the same runs the rollup counts: the fire-and-forget
    // Notify run is not listed, so it cannot fail the download either.
    assert_eq!(item(501)["ScriptStatus"], "SUCCESS");
    assert_eq!(
        item(501)["ScriptStatuses"],
        serde_json::json!([{"Name": "Tidy up", "Status": "SUCCESS"}])
    );
    assert_eq!(item(502)["ScriptStatus"], "FAILURE");
    assert_eq!(
        item(502)["ScriptStatuses"],
        serde_json::json!([{"Name": "hook.sh", "Status": "FAILURE"}])
    );
    // A queue-event script is not a post-processing script.
    assert_eq!(item(503)["ScriptStatus"], "NONE");
    assert_eq!(item(503)["ScriptStatuses"], serde_json::json!([]));
    assert_eq!(item(504)["ScriptStatus"], "NONE");
    assert_eq!(item(504)["ScriptStatuses"], serde_json::json!([]));
    // A warning is a FAILURE in NZBGet, and one FAILURE fails the job.
    assert_eq!(item(505)["ScriptStatus"], "FAILURE");
    assert_eq!(
        item(505)["ScriptStatuses"],
        serde_json::json!([
            {"Name": "Tidy up", "Status": "SUCCESS"},
            {"Name": "Notify", "Status": "FAILURE"}
        ])
    );
    // A skipped script is NONE, and a job whose only script skipped is NONE.
    assert_eq!(item(506)["ScriptStatus"], "NONE");
    assert_eq!(
        item(506)["ScriptStatuses"],
        serde_json::json!([{"Name": "Tidy up", "Status": "NONE"}])
    );
}

#[tokio::test]
async fn nzbget_history_repeat_poll_is_memo_transparent() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        401,
        HistoryStatus::Complete,
        1_700_000_600,
        Some(drone_metadata("drone-memo")),
    ))
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status_1, payload_1) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "history", "params": [], "id": "history-memo-1"}),
        "Bearer session-token",
    )
    .await;
    let (status_2, payload_2) = post_nzbget(
        app,
        serde_json::json!({"method": "history", "params": [], "id": "history-memo-2"}),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status_1, StatusCode::OK);
    assert_eq!(status_2, StatusCode::OK);
    // The second poll hits the per-job-id memo (completed_at unchanged), and
    // must reproduce the exact same entry as the freshly-built first poll.
    assert_eq!(payload_1["result"], payload_2["result"]);
    let items = payload_2["result"].as_array().unwrap();
    let item = items.iter().find(|item| item["ID"] == 401).unwrap();
    assert_eq!(item["ParStatus"], "SUCCESS");
    assert_eq!(item["Parameters"][0]["Value"], "drone-memo");
}

#[tokio::test]
async fn nzbget_config_exposes_real_categories_and_keep_history() {
    let config = test_config();
    {
        let mut config_write = config.write().await;
        config_write
            .categories
            .push(weaver_server_core::categories::CategoryConfig {
                share_dest: None,
                incomplete: Default::default(),
                content_layout: None,
                upload_cap: Default::default(),
                unpack: None,
                seeding: None,
                torrent_route: false,
                id: 1,
                name: "tv".into(),
                dest_dir: Some("/media/tv".into()),
                aliases: "series,shows".into(),
            });
    }
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        config,
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "config",
            "params": [],
            "id": "config"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    let value_for = |name: &str| {
        entries
            .iter()
            .find(|entry| entry["Name"] == name)
            .and_then(|entry| entry["Value"].as_str())
            .unwrap()
    };
    assert_eq!(value_for("KeepHistory"), "7");
    assert_eq!(value_for("Category1.Name"), "tv");
    assert_eq!(value_for("Category1.DestDir"), "/media/tv");
    assert_eq!(value_for("Category1.Aliases"), "series,shows");
    assert_eq!(value_for("Category1.Unpack"), "yes");
    // Sonarr and Radarr never read script entries, so none are sent.
    for name in [
        "Extensions",
        "ScriptOrder",
        "ScriptDir",
        "EventInterval",
        "Category1.Extensions",
        "Category1.DefScript",
    ] {
        assert!(
            entries.iter().all(|entry| entry["Name"] != name),
            "{name} must not be emitted"
        );
    }
}

#[tokio::test]
async fn nzbget_config_emits_virtual_literal_alias_categories_for_arr_test() {
    let config = test_config();
    {
        let mut config_write = config.write().await;
        config_write
            .categories
            .push(weaver_server_core::categories::CategoryConfig {
                share_dest: None,
                incomplete: Default::default(),
                content_layout: None,
                upload_cap: Default::default(),
                unpack: None,
                seeding: None,
                torrent_route: false,
                id: 1,
                name: "TV".into(),
                dest_dir: Some("/media/tv".into()),
                aliases: "sonarr, movie*".into(),
            });
    }
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        config,
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "config",
            "params": [],
            "id": "config-aliases"
        }),
        "Bearer session-token",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    let value_for = |name: &str| {
        entries
            .iter()
            .find(|entry| entry["Name"] == name)
            .and_then(|entry| entry["Value"].as_str())
            .unwrap()
    };
    let category_names = (1..=3)
        .map(|index| value_for(&format!("Category{index}.Name")))
        .collect::<Vec<_>>();

    assert_eq!(category_names, vec!["TV", "tv", "sonarr"]);
    assert_eq!(value_for("Category1.DestDir"), "/media/tv");
    assert_eq!(value_for("Category2.DestDir"), "/media/tv");
    assert_eq!(value_for("Category3.DestDir"), "/media/tv");
    assert!(entries.iter().all(|entry| entry["Value"] != "movie*"));
}

#[tokio::test]
async fn nzbget_group_final_delete_does_not_resurface_cancelled_history() {
    let db = Database::open_in_memory().unwrap();
    let job = nzbget_test_job(
        77,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![(
            weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
            "drone-delete".to_string(),
        )],
    );
    let handle = scheduler_handle_with_jobs_and_db(vec![job], db.clone()).await;
    let mut events = handle.subscribe_events();
    let mut revisions = handle.subscribe_job_changes();
    let app = nzbget_test_router(
        db.clone(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupFinalDelete", 0, "", 77],
            "id": "delete"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    wait_for_cancelled(&mut events, JobId(77)).await;
    assert!(handle.list_jobs().is_empty());
    loop {
        revisions.mark_unchanged();
        if db.get_job_history(77).unwrap().is_none() {
            break;
        }
        revisions.changed().await.unwrap();
    }
    db.flush_write_queue().await.unwrap();
    assert!(db.get_job_history(77).unwrap().is_none());

    let (status, history_payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "history",
            "params": [],
            "id": "history"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(history_payload["result"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn nzbget_editqueue_maps_arr_actions() {
    let job = nzbget_test_job(
        77,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![],
    );
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs_and_db(vec![job], db.clone()).await;
    let mut events = handle.subscribe_events();
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupDelete", 0, "", 77],
            "id": "delete"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    wait_for_cancelled(&mut events, JobId(77)).await;
    assert!(handle.list_jobs().is_empty());

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["HistoryFinalDelete", 0, "", 77],
            "id": "history-delete"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["HistoryRedownload", 0, "", 77],
            "id": "history-redownload"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], false);

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "editqueue",
            "params": ["UnsupportedAction", 0, "", 77],
            "id": "unsupported"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 3);
}

#[tokio::test]
async fn nzbget_editqueue_supports_v13_three_param_shape_with_id_array() {
    let job = nzbget_test_job(
        88,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupPause", "", [88]],
            "id": "pause-v13"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    wait_for_job_status(&handle, JobId(88), JobStatus::Paused).await;
    assert_eq!(handle.list_jobs()[0].status, JobStatus::Paused);

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupResume", "", [88]],
            "id": "resume-v13"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    wait_for_job_status(&handle, JobId(88), JobStatus::Queued).await;
    assert_eq!(handle.list_jobs()[0].status, JobStatus::Queued);
}

#[tokio::test]
async fn nzbget_editqueue_category_priority_and_parameter_updates() {
    let job = nzbget_test_job(
        90,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // nzb360 sends GroupApplyCategory (not GroupSetCategory) in legacy shape.
    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupApplyCategory", 0, "movies", [90]],
            "id": "category"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    assert_eq!(handle.list_jobs()[0].category.as_deref(), Some("movies"));

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupSetCategory", 0, "../../outside", [90]],
            "id": "unsafe-category"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);
    assert_eq!(handle.list_jobs()[0].category.as_deref(), Some("movies"));

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupSetPriority", 0, "900", [90]],
            "id": "priority"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);

    let (status, groups) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "listgroups",
            "params": [],
            "id": "groups"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let group = &groups["result"][0];
    assert_eq!(group["Category"], "movies");
    // Force is reported as set, though it dispatches as HIGH.
    assert_eq!(group["MinPriority"], 900);
    assert_eq!(group["MaxPriority"], 900);

    // Generic parameters round-trip into the Parameters list.
    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupSetParameter", 0, "MyTag=abc", [90]],
            "id": "parameter"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    let metadata = &handle.list_jobs()[0].metadata;
    assert!(
        metadata
            .iter()
            .any(|(key, value)| key == "MyTag" && value == "abc")
    );

    // Unpack passwords apply as weaver's durable password override and never
    // leak into the visible metadata/Parameters listings.
    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupSetParameter", 0, "*Unpack:Password=hunter2", [90]],
            "id": "password"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    assert_eq!(handle.list_jobs()[0].password.as_deref(), Some("hunter2"));
    assert!(
        handle.list_jobs()[0]
            .metadata
            .iter()
            .all(|(_, value)| value != "hunter2")
    );

    // An empty value clears the password again.
    let (_, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupSetParameter", 0, "*Unpack:Password=", [90]],
            "id": "password-clear"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert_eq!(handle.list_jobs()[0].password, None);
}

#[tokio::test]
async fn nzbget_editqueue_unsupported_commands_return_false_without_fault() {
    let job = nzbget_test_job(
        91,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    for command in ["FilePause", "FileDelete", "HistorySetDupeKey"] {
        let (status, payload) = post_nzbget(
            app.clone(),
            serde_json::json!({
                "method": "editqueue",
                "params": [command, 0, "", [91]],
                "id": command
            }),
            "Bearer control-key",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{command}");
        assert_eq!(payload["result"], false, "{command}");
        assert!(payload["error"].is_null(), "{command}");
    }
}

#[tokio::test]
async fn nzbget_editqueue_applies_every_found_id_past_a_missing_one() {
    let job = |id| {
        nzbget_test_job(
            id,
            JobStatus::Queued,
            weaver_server_core::DownloadState::Queued,
            100,
            0,
            vec![],
        )
    };
    let handle = scheduler_handle_with_jobs(vec![job(1), job(2)]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupPause", 0, "", [1, 99, 2]],
            "id": "pause"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    wait_for_job_status(&handle, JobId(1), JobStatus::Paused).await;
    wait_for_job_status(&handle, JobId(2), JobStatus::Paused).await;

    // NZBGet answers false only when it finds none of the ids.
    let (_, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupResume", 0, "", [98, 99]],
            "id": "resume"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], false);
}

#[tokio::test]
async fn nzbget_listgroups_lists_many_groups_in_queue_order_with_one_database_read() {
    // More groups than one chunk, half of them post-processing, so the
    // answer spans chunks and asks when post-processing began.
    let jobs = (1..=600)
        .map(|id| {
            let status = if id % 2 == 0 {
                JobStatus::Extracting
            } else {
                JobStatus::Queued
            };
            let (download_state, post_state, run_state) =
                weaver_server_core::runtime_lanes_from_status_snapshot(&status);
            JobInfo {
                download_state,
                post_state,
                run_state,
                ..nzbget_test_job(id, status, download_state, 100, 0, vec![])
            }
        })
        .collect::<Vec<_>>();
    let handle = scheduler_handle_with_jobs(jobs).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let before =
        super::super::nzbget::LISTGROUPS_DB_READS.load(std::sync::atomic::Ordering::Relaxed);
    let groups = rpc_result(app, "listgroups", serde_json::json!([])).await;
    let after =
        super::super::nzbget::LISTGROUPS_DB_READS.load(std::sync::atomic::Ordering::Relaxed);

    let ids = groups
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["NZBID"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(ids, (1..=600).collect::<Vec<_>>());
    assert_eq!(after - before, 1);
}

#[tokio::test]
async fn nzbget_editqueue_rejects_more_than_max_ids() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // One id over the 10_000-id cap; defuses a would-be orchestrator-loop
    // monopolization from a single oversized call (e.g. 100k ids).
    let ids: Vec<u64> = (1..=10_001).collect();
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupPause", 0, "", ids],
            "id": "too-many-ids"
        }),
        "Bearer control-key",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);
}

#[tokio::test]
async fn nzbget_status_classifies_downloading_while_extracting_as_active() {
    // A job the pipeline projects as still downloading during post-processing
    // (status = Extracting but download_state = Downloading — the incremental
    // extraction case) must be reported as actively downloading, NOT as a
    // standby post-processing job. `status()` must classify via the projected
    // runtime lanes (queue_item_state_from_job_info), not the coarse status.
    let job = nzbget_test_job(
        7,
        JobStatus::Extracting,
        weaver_server_core::DownloadState::Downloading,
        1_000,
        400,
        vec![],
    );
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        scheduler_handle_with_jobs(vec![job]).await,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "status", "params": [], "id": "standby"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // Actively downloading -> not standby, and not counted as a post-proc job.
    assert_eq!(payload["result"]["ServerStandBy"], false);
    assert_eq!(payload["result"]["PostJobCount"], 0);
    assert_eq!(payload["result"]["ParJobCount"], 0);
}

// The resume timer is a tokio sleep, so the test runs on the paused clock:
// time only moves when every task is idle, which makes both the wait for the
// timer's resume and the check that a cancelled timer stays quiet independent
// of how loaded the machine is.
#[tokio::test(start_paused = true)]
async fn nzbget_global_pause_resume_and_scheduleresume_auto_resume() {
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "pausedownload", "params": [], "id": 1}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    assert!(handle.is_globally_paused());

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "scheduleresume", "params": [1], "id": 2}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "status", "params": [], "id": 3}),
        "Bearer control-key",
    )
    .await;
    assert!(payload["result"]["ResumeTime"].as_u64().unwrap() > 0);

    // Wait for the timer's resume itself. The coordinator clears ResumeTime
    // before it resumes, under the same lock, so the status below sees 0. On
    // the paused clock each step is an auto-advance, not elapsed wall time.
    while handle.is_globally_paused() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "status", "params": [], "id": 4}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"]["ResumeTime"], 0);

    // A manual pause after arming a timer cancels the pending resume.
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "scheduleresume", "params": [1], "id": 5}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "pausedownload", "params": [], "id": 6}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    tokio::time::sleep(std::time::Duration::from_millis(1600)).await;
    assert!(
        handle.is_globally_paused(),
        "manual pause must cancel a pending scheduled resume"
    );

    let (_, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "resumedownload", "params": [], "id": 7}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert!(!handle.is_globally_paused());
}

#[tokio::test]
async fn nzbget_rate_persists_limit_and_pausescan_toggles_watch_folder() {
    let db = Database::open_in_memory().unwrap();
    let config = test_config();
    let kept_upload = weaver_server_core::proxies::Bandwidth {
        download_bps: None,
        upload_bps: Some(4096),
        split: None,
    };
    db.set_network_bandwidth(&kept_upload).unwrap();
    config.write().await.bandwidth = kept_upload;
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db.clone(),
        handle,
        config.clone(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "rate", "params": [2500], "id": "rate"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    let limited = weaver_server_core::proxies::Bandwidth {
        download_bps: Some(2500 * 1024),
        upload_bps: Some(4096),
        split: None,
    };
    assert_eq!(config.read().await.bandwidth, limited);
    assert_eq!(db.network_bandwidth().unwrap(), limited);

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "rate", "params": [0], "id": "unlimited"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert_eq!(config.read().await.bandwidth, kept_upload);
    assert_eq!(db.network_bandwidth().unwrap(), kept_upload);

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "pausescan", "params": [], "id": "pausescan"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert!(config.read().await.watch_folder.scanning_paused);
    assert_eq!(
        db.get_setting("watch_folder.scanning_paused")
            .unwrap()
            .as_deref(),
        Some("true")
    );

    let (_, status_payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "status", "params": [], "id": "status"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status_payload["result"]["ScanPaused"], true);

    let (_, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "resumescan", "params": [], "id": "resumescan"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert!(!config.read().await.watch_folder.scanning_paused);
}

// NZBGet's DownloadLimit of 0 is no limit, and it has no stopped rate. With no
// limit Weaver answers 0 and not paused; with a limit, that limit; with the
// limit at 0, which in Weaver lets nothing through, paused and standing by,
// never no limit. `rate 0` keeps NZBGet's meaning: no limit, not a stop.
#[tokio::test]
async fn nzbget_status_reports_a_stopped_rate_as_paused_never_as_unlimited() {
    let db = Database::open_in_memory().unwrap();
    let config = test_config();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db.clone(),
        handle,
        config.clone(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let fields = |status: &serde_json::Value| {
        (
            status["DownloadLimit"].clone(),
            status["DownloadPaused"].clone(),
            status["ServerPaused"].clone(),
            status["Download2Paused"].clone(),
            status["ServerStandBy"].clone(),
        )
    };
    let answer = |limit: u64, paused: bool| {
        (
            serde_json::json!(limit),
            serde_json::json!(paused),
            serde_json::json!(paused),
            serde_json::json!(paused),
            serde_json::json!(true),
        )
    };

    config.write().await.bandwidth.download_bps = None;
    let status = rpc_result(app.clone(), "status", serde_json::json!([])).await;
    assert_eq!(fields(&status), answer(0, false), "no limit");

    config.write().await.bandwidth.download_bps = Some(2500 * 1024);
    let status = rpc_result(app.clone(), "status", serde_json::json!([])).await;
    assert_eq!(fields(&status), answer(2500 * 1024, false), "a limit");

    config.write().await.bandwidth.download_bps = Some(0);
    let status = rpc_result(app.clone(), "status", serde_json::json!([])).await;
    assert_eq!(fields(&status), answer(0, true), "stopped");

    // From the stop, NZBGet's `rate 0` lifts the limit.
    assert_eq!(
        rpc_result(app.clone(), "rate", serde_json::json!([0])).await,
        true
    );
    assert_eq!(config.read().await.bandwidth.download_bps, None);
    assert_eq!(db.network_bandwidth().unwrap().download_bps, None);
    let status = rpc_result(app, "status", serde_json::json!([])).await;
    assert_eq!(fields(&status), answer(0, false), "rate 0 after the stop");

    // A schedule window that sets the limit to 0 stops downloads too, with
    // no saved limit: paused and standing by. DownloadLimit stays the saved
    // limit, none.
    let queue = scheduler_handle_with_jobs(vec![]).await;
    let state = queue.state.clone();
    let app = nzbget_test_router(
        db.clone(),
        queue,
        config.clone(),
        api_key_cache("control-key", CallerScope::Control),
    );
    state.set_download_block(weaver_server_core::DownloadBlockState {
        scheduled_speed_limit: Some(0),
        speed_limit_in_force: Some(0),
        speed_limit_by_schedule: true,
        ..weaver_server_core::DownloadBlockState::default()
    });
    let status = rpc_result(app, "status", serde_json::json!([])).await;
    assert_eq!(fields(&status), answer(0, true), "scheduled stop");
}

// With a job downloading, Weaver is not standing by, until a stop holds every
// download back: then it stands by because of the stop, saved or scheduled.
#[tokio::test]
async fn nzbget_status_stands_by_for_a_stop_with_a_job_downloading() {
    let db = Database::open_in_memory().unwrap();
    let config = test_config();
    let job = nzbget_test_job(
        97,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        5_174_000_000,
        815_000_000,
        vec![],
    );
    let queue = scheduler_handle_with_jobs(vec![job]).await;
    let state = queue.state.clone();
    let app = nzbget_test_router(
        db,
        queue,
        config.clone(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let fields = |status: &serde_json::Value| {
        (
            status["DownloadPaused"].clone(),
            status["ServerStandBy"].clone(),
        )
    };
    let paused_and_standing_by = |both: bool| (serde_json::json!(both), serde_json::json!(both));

    config.write().await.bandwidth.download_bps = None;
    let status = rpc_result(app.clone(), "status", serde_json::json!([])).await;
    assert_eq!(
        fields(&status),
        paused_and_standing_by(false),
        "downloading"
    );

    config.write().await.bandwidth.download_bps = Some(0);
    let status = rpc_result(app.clone(), "status", serde_json::json!([])).await;
    assert_eq!(fields(&status), paused_and_standing_by(true), "saved stop");

    config.write().await.bandwidth.download_bps = None;
    state.set_download_block(weaver_server_core::DownloadBlockState {
        scheduled_speed_limit: Some(0),
        speed_limit_in_force: Some(0),
        speed_limit_by_schedule: true,
        ..weaver_server_core::DownloadBlockState::default()
    });
    let status = rpc_result(app.clone(), "status", serde_json::json!([])).await;
    assert_eq!(
        fields(&status),
        paused_and_standing_by(true),
        "scheduled stop"
    );

    state.set_download_block(weaver_server_core::DownloadBlockState::default());
    let status = rpc_result(app, "status", serde_json::json!([])).await;
    assert_eq!(
        fields(&status),
        paused_and_standing_by(false),
        "window over"
    );
}

#[tokio::test]
async fn nzbget_history_reports_compound_status_history_time_and_stage_timings() {
    let db = Database::open_in_memory().unwrap();
    // A fifth of the job was optional recovery data, so it stays repairable
    // down to (1000 - 400) / (1000 - 200) = 75% health.
    let mut complete = nzbget_history_row(400, HistoryStatus::Complete, 1_700_000_400, None);
    complete.total_bytes = 1_000;
    complete.optional_recovery_bytes = 200;
    db.insert_job_history(&complete).unwrap();
    db.insert_job_history(&nzbget_history_row(
        401,
        HistoryStatus::Failed,
        1_700_000_500,
        None,
    ))
    .unwrap();
    db.insert_job_history(&nzbget_history_row(
        402,
        HistoryStatus::Cancelled,
        1_700_000_600,
        None,
    ))
    .unwrap();
    // Stage boundaries in epoch milliseconds: 300s download, 40s repair.
    let stage_event =
        |kind: EventKind, timestamp: i64| weaver_server_core::history::timeline::JobEvent {
            job_id: 400,
            timestamp,
            kind: kind.into(),
            message: String::new(),
            file_id: None,
        };
    db.insert_job_events(&[
        stage_event(EventKind::DownloadStarted, 1_700_000_000_000),
        stage_event(EventKind::DownloadFinished, 1_700_000_300_000),
        stage_event(EventKind::RepairStarted, 1_700_000_310_000),
        stage_event(EventKind::RepairComplete, 1_700_000_350_000),
    ])
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "history", "params": [false], "id": "history"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = payload["result"].as_array().unwrap();
    let by_id = |id: u64| items.iter().find(|item| item["ID"] == id).unwrap();
    assert_eq!(by_id(400)["Status"], "SUCCESS/ALL");
    assert_eq!(by_id(400)["HistoryTime"], 1_700_000_400);
    assert_eq!(by_id(400)["DownloadTimeSec"], 300);
    assert_eq!(by_id(400)["RepairTimeSec"], 40);
    assert_eq!(by_id(400)["PostTotalTimeSec"], 40);
    assert_eq!(by_id(400)["CriticalHealth"], 750);
    assert_eq!(by_id(401)["CriticalHealth"], 1000);
    assert_eq!(by_id(401)["Status"], "DELETED/HEALTH");
    assert_eq!(by_id(401)["DownloadTimeSec"], 0);
    assert_eq!(by_id(402)["Status"], "DELETED/MANUAL");
    assert_eq!(by_id(402)["Deleted"], true);
}

// A failed job whose repair ran from 310 s to 340 s, then extracted until
// 400 s and ended at 405 s. Its repair failure is said as the job ends and
// recorded at the moment its repair stopped, so the facade's repair time is
// the 30 s the repair ran, and extraction keeps its own 60 s.
#[tokio::test]
async fn nzbget_history_repair_time_of_a_failed_job_is_the_repair_alone() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        403,
        HistoryStatus::Failed,
        1_700_000_405,
        None,
    ))
    .unwrap();
    let job_id = JobId(403);
    let repair_ended = 1_700_000_340_000;
    let recorded = [
        (PipelineEvent::DownloadStarted { job_id }, 1_700_000_000_000),
        (
            PipelineEvent::DownloadFinished {
                job_id,
                finalization_pending: false,
            },
            1_700_000_300_000,
        ),
        (PipelineEvent::RepairStarted { job_id }, 1_700_000_310_000),
        (PipelineEvent::ExtractionReady { job_id }, repair_ended),
        (
            PipelineEvent::ExtractionComplete { job_id },
            1_700_000_400_000,
        ),
        (
            PipelineEvent::RepairFailed {
                job_id,
                fault: weaver_server_core::events::model::NotRepairable {
                    damaged: 2,
                    reachable: 1,
                },
                ended_at_ms: Some(repair_ended),
            },
            1_700_000_405_000,
        ),
    ];
    let rows: Vec<_> = recorded
        .iter()
        .filter_map(|(event, now)| crate::wiring::job_event_row(event, *now))
        .collect();
    assert_eq!(rows.len(), recorded.len());
    assert_eq!(
        rows.last().map(|row| (row.kind.clone(), row.timestamp)),
        Some((EventKind::RepairFailed.into(), repair_ended)),
        "the failure is recorded when its repair stopped"
    );
    db.insert_job_events(&rows).unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "history", "params": [false], "id": "history"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let item = payload["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["ID"] == 403)
        .unwrap();
    assert_eq!(item["RepairTimeSec"], 30);
    assert_eq!(item["UnpackTimeSec"], 60);
    assert_eq!(item["PostTotalTimeSec"], 90);
}

#[tokio::test]
async fn nzbget_listfiles_reports_nzb_files_with_progress() {
    let db = Database::open_in_memory().unwrap();
    let mut job = nzbget_test_job(
        55,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        700_000,
        150_000,
        vec![],
    );
    // The job's snapshot as its download publishes it: 150_000 bytes of
    // alpha.rar in, nothing of beta.par2, which is held back until a loss
    // asks for it.
    job.file_remaining_bytes = vec![450_000, 100_000];
    job.file_parked_bytes = vec![0, 100_000];
    db.create_active_job(&weaver_server_core::ActiveJob {
        job_id: JobId(55),
        nzb_hash: [7u8; 32],
        nzb_path: "/tmp/weaver/nzb/55.nzb".into(),
        nzb_zstd: two_file_nzb().into_bytes(),
        output_dir: weaver_server_disk::store::Location::local("/tmp/weaver/intermediate/55"),
        created_at: 1_700_000_000,
        category: Some("tv".into()),
        metadata: vec![],
        status: weaver_server_core::jobs::model::ActiveStatus::Downloading,
        download_state: weaver_server_core::jobs::model::DownloadState::Downloading,
        post_state: weaver_server_core::jobs::model::PostState::Idle,
        run_state: weaver_server_core::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    })
    .unwrap();
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(db, handle, test_config(), ApiKeyCache::default());

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "listfiles", "params": [0, 0, 55], "id": "files"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let files = payload["result"].as_array().unwrap();
    assert_eq!(files.len(), 2);
    let alpha = files
        .iter()
        .find(|file| file["Filename"] == "alpha.rar")
        .unwrap();
    assert_eq!(alpha["NZBID"], 55);
    assert_eq!(alpha["FileSizeLo"], 600_000);
    assert_eq!(alpha["RemainingSizeLo"], 450_000);
    assert_eq!(alpha["Paused"], false);
    let beta = files
        .iter()
        .find(|file| file["Filename"] == "beta.par2")
        .unwrap();
    assert_eq!(beta["FileSizeLo"], 100_000);
    assert_eq!(beta["RemainingSizeLo"], 100_000);
    assert_eq!(beta["Paused"], true);
    assert_eq!(beta["Progress"], 0);

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "listfiles", "params": [0, 0, 9999], "id": "missing"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);
}

#[tokio::test]
async fn nzbget_postqueue_and_group_post_fields_report_stage_progress() {
    let mut job = nzbget_test_job(
        60,
        JobStatus::Repairing,
        weaver_server_core::DownloadState::Complete,
        1_000_000,
        1_000_000,
        vec![],
    );
    job.post_state = weaver_server_core::PostState::Repairing;
    job.phase_progress = vec![weaver_server_core::JobPhaseProgress {
        phase: weaver_server_core::JobPhase::Repairing,
        completed_bytes: 500_000,
        total_bytes: 1_000_000,
        progress_percent: 50.0,
        rate_bps: Some(1_000_000),
        estimated_remaining_ms: Some(500),
        started_at_epoch_ms: 1_700_000_000_000.0,
        updated_at_epoch_ms: 1_700_000_004_000.0,
    }];
    let mut queued = nzbget_test_job(
        61,
        JobStatus::QueuedPostProcessing,
        weaver_server_core::DownloadState::Complete,
        1_000_000,
        1_000_000,
        vec![],
    );
    queued.post_state = weaver_server_core::PostState::QueuedPostProcessing;
    let handle = scheduler_handle_with_jobs(vec![job, queued]).await;
    // Post-processing began with verification 10 s before the repair stage.
    let db = Database::open_in_memory().unwrap();
    db.insert_job_events(&[weaver_server_core::history::timeline::JobEvent {
        job_id: 60,
        timestamp: 1_699_999_990_000,
        kind: EventKind::JobVerificationStarted.into(),
        message: String::new(),
        file_id: None,
    }])
    .unwrap();
    let app = nzbget_test_router(db, handle, test_config(), ApiKeyCache::default());

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "postqueue", "params": [0], "id": "postqueue"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entry = &payload["result"][0];
    assert_eq!(entry["NZBID"], 60);
    assert_eq!(entry["Stage"], "REPAIRING");
    assert_eq!(entry["StageProgress"], 500);
    assert_eq!(entry["StageTimeSec"], 4);
    assert_eq!(entry["TotalTimeSec"], 14);
    assert_eq!(payload["result"][1]["NZBID"], 61);
    assert_eq!(payload["result"][1]["Stage"], "QUEUED");

    let (_, status_payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "status", "params": [], "id": "status"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status_payload["result"]["PostJobCount"], 2);
    // Nothing has been downloaded, however long the server has been up.
    assert_eq!(status_payload["result"]["DownloadTimeSec"], 0);

    let (_, groups) = post_nzbget(
        app,
        serde_json::json!({"method": "listgroups", "params": [], "id": "groups"}),
        "Bearer session-token",
    )
    .await;
    let group = &groups["result"][0];
    assert_eq!(group["Status"], "REPAIRING");
    assert_eq!(group["PostStageProgress"], 500);
    assert_eq!(group["PostInfoText"], "Repairing (50%)");
    assert_eq!(group["PostStageTimeSec"], 4);
    assert_eq!(group["PostTotalTimeSec"], 14);
}

#[tokio::test]
async fn nzbget_log_and_loadlog_expose_job_events() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_events(&[
        weaver_server_core::history::timeline::JobEvent {
            job_id: 42,
            timestamp: 1_700_000_100,
            kind: EventKind::DownloadStarted.into(),
            message: "download started".into(),
            file_id: None,
        },
        weaver_server_core::history::timeline::JobEvent {
            job_id: 42,
            timestamp: 1_700_000_200,
            kind: EventKind::RepairFailed.into(),
            message: "repair failed hard".into(),
            file_id: None,
        },
    ])
    .unwrap();
    let job = nzbget_test_job(
        42,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        100,
        10,
        vec![],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(db, handle, test_config(), ApiKeyCache::default());

    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "loadlog", "params": [42, 0, 100], "id": "loadlog"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["Kind"], "INFO");
    assert_eq!(entries[1]["Kind"], "ERROR");
    assert_eq!(entries[1]["Text"], "repair failed hard");
    assert_ne!(entries[0]["ID"], entries[1]["ID"]);
    assert_eq!(entries[0]["Time"], entries[1]["Time"]);
    let second_id = entries[1]["ID"].as_u64().unwrap();

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "loadlog",
            "params": [42, second_id, 100],
            "id": "loadlog-page"
        }),
        "Bearer session-token",
    )
    .await;
    let page = payload["result"].as_array().unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0]["ID"], second_id);

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "log", "params": [0, 20], "id": "log"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(
        entries[0]["Text"]
            .as_str()
            .unwrap()
            .starts_with("[Silver.Horizon.S05")
    );
}

#[tokio::test]
async fn nzbget_log_returns_at_most_its_cap_newest_entries() {
    let db = Database::open_in_memory().unwrap();
    let events: Vec<weaver_server_core::history::timeline::JobEvent> = (0..1_005)
        .map(|n| weaver_server_core::JobEvent {
            job_id: 42,
            timestamp: 1_700_000_000 + n,
            kind: EventKind::JobCreated.into(),
            message: format!("event {n}"),
            file_id: None,
        })
        .collect();
    db.insert_job_events(&events).unwrap();
    let job = nzbget_test_job(
        42,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        100,
        10,
        vec![],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(db, handle, test_config(), ApiKeyCache::default());

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "log", "params": [0, 5_000], "id": "log"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    assert_eq!(entries.len(), 1000);
    assert!(entries[0]["Text"].as_str().unwrap().ends_with("event 5"));
    assert!(
        entries[999]["Text"]
            .as_str()
            .unwrap()
            .ends_with("event 1004")
    );
}

#[tokio::test]
async fn nzbget_appendurl_validates_url_and_shape() {
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    refuse_private_destinations(&handle, &db);
    let app = nzbget_test_router(
        db,
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // Legacy nzb360 shape with a non-URL in the URL slot is rejected.
    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "appendurl",
            "params": ["release.nzb", "tv", 0, false, "not-a-url"],
            "id": "bad-url"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);

    // Private addresses are refused by the fetch guard rather than fetched.
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "appendurl",
            "params": ["release.nzb", "tv", 0, false, "http://127.0.0.1:9/x.nzb"],
            "id": "private-url"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["error"]["code"], 2);
}

const XMLRPC_VERSION_CALL: &str = r#"<?xml version="1.0"?>
<methodCall><methodName>version</methodName><params/></methodCall>"#;

#[tokio::test]
async fn nzbget_xmlrpc_version_and_unknown_method_roundtrip() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, body) =
        post_nzbget_xmlrpc(app.clone(), XMLRPC_VERSION_CALL, "Bearer session-token").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("<methodResponse><params><param><value><string>16.0-weaver</string></value></param></params></methodResponse>"),
        "unexpected body: {body}"
    );

    let call = r#"<methodCall><methodName>bogusmethod</methodName></methodCall>"#;
    let (status, body) = post_nzbget_xmlrpc(app, call, "Bearer session-token").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("<fault>"), "unexpected body: {body}");
    assert!(body.contains("faultCode"), "unexpected body: {body}");
}

#[tokio::test]
async fn nzbget_xmlrpc_rejects_invalid_credentials() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, body) =
        post_nzbget_xmlrpc(app, XMLRPC_VERSION_CALL, &basic_auth("wrong-token")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(body.contains("<fault>"), "unexpected body: {body}");
}

#[tokio::test]
async fn nzbget_xmlrpc_editqueue_nzb360_shape_pauses_group() {
    let job = nzbget_test_job(
        77,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![],
    );
    let handle = scheduler_handle_with_jobs(vec![job]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // Exact nzb360 wire shape: 4-arg legacy editqueue with int offset and an
    // <array> of ids.
    let call = r#"<?xml version="1.0"?>
<methodCall>
  <methodName>editqueue</methodName>
  <params>
    <param><value><string>GroupPause</string></value></param>
    <param><value><i4>0</i4></value></param>
    <param><value><string></string></value></param>
    <param><value><array><data><value><i4>77</i4></value></data></array></value></param>
  </params>
</methodCall>"#;
    let (status, body) = post_nzbget_xmlrpc(app.clone(), call, "Bearer control-key").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("<value><boolean>1</boolean></value>"),
        "unexpected body: {body}"
    );
    wait_for_job_status(&handle, JobId(77), JobStatus::Paused).await;
    assert_eq!(handle.list_jobs()[0].status, JobStatus::Paused);

    // Read scope may not drive control methods over XML-RPC either.
    let read_app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        scheduler_handle_with_jobs(vec![]).await,
        test_config(),
        api_key_cache("read-key", CallerScope::Read),
    );
    let call = call.replace("GroupPause", "GroupResume");
    let (status, body) = post_nzbget_xmlrpc(read_app, &call, "Bearer read-key").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body.contains("<fault>"), "unexpected body: {body}");
}

#[tokio::test]
async fn nzbget_xmlrpc_append_returns_job_id() {
    use base64::Engine as _;

    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let content = base64::engine::general_purpose::STANDARD.encode(minimal_nzb("XmlAdd"));
    let call = format!(
        r#"<?xml version="1.0"?>
<methodCall>
  <methodName>append</methodName>
  <params>
    <param><value><string>XmlAdd.nzb</string></value></param>
    <param><value><string>{content}</string></value></param>
    <param><value><string>tv</string></value></param>
    <param><value><i4>0</i4></value></param>
    <param><value><boolean>0</boolean></value></param>
    <param><value><boolean>0</boolean></value></param>
    <param><value><string></string></value></param>
    <param><value><i4>0</i4></value></param>
    <param><value><string>Score</string></value></param>
  </params>
</methodCall>"#
    );
    let (status, body) = post_nzbget_xmlrpc(app.clone(), &call, "Bearer control-key").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("<i4>"), "unexpected body: {body}");
    let jobs = handle.list_jobs();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].category.as_deref(), Some("tv"));

    // listgroups over XML-RPC returns a struct array for the added job.
    let call = r#"<methodCall><methodName>listgroups</methodName></methodCall>"#;
    let (status, body) = post_nzbget_xmlrpc(app, call, "Bearer control-key").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("<member><name>NZBID</name>"),
        "unexpected body: {body}"
    );
    assert!(
        body.contains("<name>Status</name><value><string>QUEUED</string></value>"),
        "unexpected body: {body}"
    );
}

#[tokio::test]
async fn nzbget_loadconfig_alias_exposes_categories() {
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "loadconfig", "params": [], "id": "loadconfig"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .any(|entry| entry["Name"] == "Category1.Name")
    );
}

#[tokio::test]
async fn nzbget_editqueue_move_commands_reorder_queue() {
    let handle = scheduler_handle_with_jobs(vec![
        reorder_test_job(1),
        reorder_test_job(2),
        reorder_test_job(3),
    ])
    .await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // nzb360 legacy shape: MoveTop with the id array in position 3.
    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupMoveTop", 0, "", [3]],
            "id": "top"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], true);
    assert_eq!(listgroups_ids(app.clone()).await, vec![3, 1, 2]);

    // nzb360 MoveOffset: delta rides in the legacy Offset argument.
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupMoveOffset", 2, "", [3]],
            "id": "offset"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert_eq!(listgroups_ids(app.clone()).await, vec![1, 2, 3]);

    // v13+ shape: delta as the Param string, ids as an array.
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupMoveOffset", "-1", [2]],
            "id": "offset-v13"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert_eq!(listgroups_ids(app.clone()).await, vec![2, 1, 3]);

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupMoveBottom", 0, "", [2]],
            "id": "bottom"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert_eq!(listgroups_ids(app.clone()).await, vec![1, 3, 2]);

    // Unknown ids answer false, matching the other editqueue commands.
    let (_, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "editqueue",
            "params": ["GroupMoveTop", 0, "", [99]],
            "id": "missing"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], false);
}

#[tokio::test]
async fn nzbget_servervolumes_report_quota_window_usage() {
    use chrono::TimeZone as _;

    let db = Database::open_in_memory().unwrap();
    db.insert_server(&weaver_server_core::servers::ServerConfig {
        id: 1,
        host: "news.example.com".into(),
        port: 563,
        tls: true,
        username: None,
        password: None,
        connections: 8,
        active: true,
        supports_pipelining: false,
        pipelining_depth: None,
        priority: 0,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: Default::default(),
        tls_ca_cert: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: false,
    })
    .unwrap();
    db.upsert_server_download_usage(&weaver_server_core::servers::ServerDownloadUsage {
        server_id: 1,
        lifetime_bytes: 5 * 1024 * 1024,
        quota_baseline_bytes: 2 * 1024 * 1024,
        window_start: Some(chrono::Utc.timestamp_opt(1_700_000_000, 0).unwrap()),
        window_end: None,
        updated_at: chrono::Utc.timestamp_opt(1_700_000_500, 0).unwrap(),
    })
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "servervolumes", "params": [], "id": "volumes"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    assert_eq!(entries.len(), 2, "aggregate entry plus one server");
    assert_eq!(entries[0]["ServerID"], 0);
    assert_eq!(entries[0]["TotalSizeMB"], 5);
    assert_eq!(entries[1]["ServerID"], 1);
    assert_eq!(entries[1]["TotalSizeMB"], 5);
    assert_eq!(entries[1]["CustomSizeMB"], 3);
    assert_eq!(entries[1]["CustomTime"], 1_700_000_000);
    // Weaver tracks no rolling series, but NZBGet's wire contract is
    // fixed-length windows (60 sec / 60 min / 24 hr), zero-filled — a strict
    // client may index a fixed offset, so we keep the lengths.
    assert_eq!(entries[1]["BytesPerSeconds"].as_array().unwrap().len(), 60);
    assert_eq!(entries[1]["BytesPerMinutes"].as_array().unwrap().len(), 60);
    assert_eq!(entries[1]["BytesPerHours"].as_array().unwrap().len(), 24);
}

#[tokio::test]
async fn nzbget_scheduleresume_persists_and_recovers_across_restart() {
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        db.clone(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "pausedownload", "params": [], "id": 1}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "scheduleresume", "params": [3600], "id": 2}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    let stored = db
        .get_setting("nzbget.scheduled_resume_at")
        .unwrap()
        .expect("scheduleresume must persist its deadline");
    assert!(stored.parse::<u64>().unwrap() > 0);

    // A manual resume clears the persisted deadline.
    let (_, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "resumedownload", "params": [], "id": 3}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(payload["result"], true);
    assert_eq!(db.get_setting("nzbget.scheduled_resume_at").unwrap(), None);

    // Simulate a restart with an elapsed deadline: the recovery task resumes
    // downloads and clears the setting.
    db.set_setting("nzbget.scheduled_resume_at", "1000")
        .unwrap();
    handle.pause_all().await.unwrap();
    assert!(handle.is_globally_paused());
    let _restarted = nzbget_test_router(
        db.clone(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    // An elapsed scheduled resume must resume downloads at startup and clear
    // the setting. Wait for each outcome itself; the runner bounds a miss.
    while handle.is_globally_paused() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    while db
        .get_setting("nzbget.scheduled_resume_at")
        .unwrap()
        .is_some()
    {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

// A sync of the feeds is taken, and refused by a build without them.
#[tokio::test]
async fn nzbget_fetchfeeds_is_refused_by_a_build_without_rss_feeds() {
    use weaver_server_core::settings::model::RssFeeds;

    for (rss_feeds, taken) in [(RssFeeds::Built, true), (RssFeeds::LeftOut, false)] {
        let mut db = Database::open_in_memory().unwrap();
        db.set_rss_feeds(rss_feeds);
        let app = nzbget_test_router(
            db,
            test_scheduler_handle(),
            test_config(),
            ApiKeyCache::default(),
        );
        let (_, payload) = post_nzbget(
            app,
            serde_json::json!({"method": "fetchfeeds", "params": [], "id": "fetch"}),
            "Bearer session-token",
        )
        .await;
        assert_eq!(payload["result"] == true, taken, "{payload}");
        assert_eq!(payload["error"].is_object(), !taken, "{payload}");
    }
}

#[tokio::test]
async fn nzbget_feed_bridge_exposes_weaver_rss() {
    let db = Database::open_in_memory().unwrap();
    db.insert_rss_feed(&weaver_server_core::RssFeedRow {
        scripts: Vec::new(),
        id: 1,
        name: "feed".into(),
        url: "https://files.example/rss".into(),
        enabled: true,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: Some("tv".into()),
        default_metadata: vec![],
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    })
    .unwrap();
    db.insert_rss_seen_item(&weaver_server_core::RssSeenItemRow {
        feed_id: 1,
        item_id: "item-1".into(),
        item_title: "Show.S01E01.720p".into(),
        published_at: Some(1_700_000_000),
        size_bytes: Some(750 * 1024 * 1024),
        decision: weaver_server_core::RssSeenDecision::Submitted,
        seen_at: 1_700_000_100,
        job_id: Some(10),
        item_url: Some("https://files.example/get/1".into()),
        error: None,
    })
    .unwrap();
    db.insert_rss_seen_item(&weaver_server_core::RssSeenItemRow {
        feed_id: 1,
        item_id: "item-2".into(),
        item_title: "Show.S01E02.720p".into(),
        published_at: Some(1_700_000_200),
        size_bytes: None,
        decision: weaver_server_core::RssSeenDecision::Ignored,
        seen_at: 1_700_000_300,
        job_id: None,
        item_url: None,
        error: None,
    })
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        ApiKeyCache::default(),
    );

    // Feeds surface as FeedN config entries.
    let (status, payload) = post_nzbget(
        app.clone(),
        serde_json::json!({"method": "loadconfig", "params": [], "id": "feeds-config"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let entries = payload["result"].as_array().unwrap();
    let by_name = |name: &str| {
        entries
            .iter()
            .find(|entry| entry["Name"] == name)
            .unwrap_or_else(|| panic!("missing config entry {name}"))["Value"]
            .clone()
    };
    assert_eq!(by_name("Feed1.Name"), "feed");
    // The feed URL is intentionally NOT exposed: it embeds the site's API key and
    // config/loadconfig are reachable with a read-scoped key. Only Name + Interval.
    assert!(
        entries.iter().all(|entry| entry["Name"] != "Feed1.URL"),
        "feed URL must not be exposed via config"
    );
    assert_eq!(by_name("Feed1.Interval"), "15");

    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "viewfeed", "params": [1], "id": "viewfeed"}),
        "Bearer session-token",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = payload["result"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let grabbed = items
        .iter()
        .find(|item| item["Title"] == "Show.S01E01.720p")
        .unwrap();
    assert_eq!(grabbed["Status"], "FETCHED");
    assert_eq!(grabbed["MatchStatus"], "ACCEPTED");
    assert_eq!(grabbed["SizeMB"], 750);
    let skipped = items
        .iter()
        .find(|item| item["Title"] == "Show.S01E02.720p")
        .unwrap();
    assert_eq!(skipped["Status"], "BACKLOG");
    assert_eq!(skipped["MatchStatus"], "IGNORED");
}

#[tokio::test]
async fn nzbget_rpc_routes_accept_bodies_beyond_default_axum_limit() {
    use base64::Engine as _;

    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        scheduler_handle_with_jobs(vec![]).await,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // 3 MiB of base64 payload: over axum's 2 MiB default, far under the NZB
    // upload limit. Not a valid NZB, so append answers 0 — reaching the RPC
    // layer at all is what this guards (a missing limit override yields 413).
    let content = base64::engine::general_purpose::STANDARD.encode(vec![b'x'; 3 * 1024 * 1024]);
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({
            "method": "append",
            "params": ["big.nzb", content],
            "id": "big-body"
        }),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["result"], 0);
}

#[tokio::test]
async fn resolve_scope_requires_explicit_auth_when_login_is_disabled() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let headers = HeaderMap::new();
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;
    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn resolve_scope_rejects_process_token_bearer_without_login() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer session-token"),
    );
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;
    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn resolve_scope_accepts_session_cookie_only_from_trusted_peer() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        HeaderValue::from_static("weaver_session=session-token"),
    );

    let security = {
        let security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
        security
    };
    let peer = "127.0.0.1:49152".parse().unwrap();
    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::TrustedPeer(Some(peer)),
        &headers,
    )
    .await;

    assert_eq!(result, Ok(CallerScope::Local));
}

#[tokio::test]
async fn resolve_scope_rejects_trusted_session_cookie_when_login_is_enabled() {
    let db = Database::open_in_memory().unwrap();
    let password_hash = hash_password(&test_password()).unwrap();
    let auth_cache = LoginAuthCache::default();
    auth_cache.replace(Some(CachedLoginAuth::new(
        "admin",
        password_hash,
        &weaver_server_core::auth::SigningKeys::derive(
            &weaver_server_core::persistence::encryption::EncryptionKey::generate(),
        )
        .unwrap(),
    )));
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        HeaderValue::from_static("weaver_session=session-token"),
    );
    let security = {
        let security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.set_trusted_cidrs(vec!["0.0.0.0/0".parse().unwrap()]);
        security
    };
    let peer = "192.0.2.1:49152".parse().unwrap();

    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::TrustedPeer(Some(peer)),
        &headers,
    )
    .await;

    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn resolve_scope_rejects_session_cookie_from_untrusted_peer() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        HeaderValue::from_static("weaver_session=session-token"),
    );
    let security = {
        let security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
        security
    };
    let peer = "192.0.2.1:49152".parse().unwrap();

    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::TrustedPeer(Some(peer)),
        &headers,
    )
    .await;

    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn explicit_invalid_api_key_does_not_fall_back_to_trusted_browser_cookie() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer invalid"),
    );
    headers.insert(
        header::COOKIE,
        HeaderValue::from_static("weaver_session=session-token"),
    );
    let security = {
        let security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
        security
    };
    let peer = "127.0.0.1:49152".parse().unwrap();

    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::TrustedPeer(Some(peer)),
        &headers,
    )
    .await;

    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn conflicting_api_key_headers_are_rejected() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer first"),
    );
    headers.insert("x-api-key", HeaderValue::from_static("second"));
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();

    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;

    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn resolve_scope_rejects_process_token_in_x_api_key() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let mut headers = HeaderMap::new();
    headers.insert("x-api-key", HeaderValue::from_static("session-token"));
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();

    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;

    assert_eq!(result, Err(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn resolve_scope_accepts_cached_jwt_without_db_lookup() {
    let db = Database::open_in_memory().unwrap();
    let password_hash = hash_password(&test_password()).unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let auth = CachedLoginAuth::new(
        "admin",
        password_hash,
        &weaver_server_core::auth::SigningKeys::derive(
            &weaver_server_core::persistence::encryption::EncryptionKey::generate(),
        )
        .unwrap(),
    );
    let token = jwt::create_jwt("admin", &auth.jwt_secret, JWT_TTL_SECS);
    auth_cache.replace(Some(auth));

    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("weaver_jwt={token}")).unwrap(),
    );

    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;
    assert_eq!(result, Ok(CallerScope::Admin));
}

#[tokio::test]
async fn resolve_scope_accepts_cached_api_key_without_db_lookup() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    let raw_key = "wvr_cached";
    api_key_cache.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(raw_key),
        id: 42,
        scope: CallerScope::Read,
    });

    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {raw_key}")).unwrap(),
    );

    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    let result = auth::resolve_scope(
        &db,
        &auth_cache,
        &api_key_cache,
        "session-token",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;
    assert_eq!(result, Ok(CallerScope::Read));
}

#[tokio::test]
async fn login_handler_rejects_legacy_scrypt_hash() {
    let _turn = login_turn().await;
    let db = Database::open_in_memory().unwrap();
    let legacy_hash =
        "$scrypt$ln=16,r=8,p=1$MDAwMDAwMDAwMDAwMDAwMA$MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA"
            .to_string();
    db.set_auth_credentials("admin", &legacy_hash).unwrap();
    let auth_cache = LoginAuthCache::from_credentials(
        db.get_auth_credentials().unwrap(),
        &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
    );
    let app = auth_test_router(db.clone(), auth_cache.clone());

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(login_body("admin", &test_password()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let stored = db.get_auth_credentials().unwrap().unwrap();
    assert_eq!(stored.password_hash, legacy_hash);
    assert_eq!(auth_cache.snapshot().unwrap().password_hash, legacy_hash);
}

#[tokio::test]
async fn login_handler_wrong_password_keeps_argon2_hash_and_cache() {
    let _turn = login_turn().await;
    let db = Database::open_in_memory().unwrap();
    let argon2_hash = hash_password(&test_password()).unwrap();
    db.set_auth_credentials("admin", &argon2_hash).unwrap();
    let auth_cache = LoginAuthCache::from_credentials(
        db.get_auth_credentials().unwrap(),
        &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
    );
    let original = auth_cache.snapshot().unwrap();
    let app = auth_test_router(db.clone(), auth_cache.clone());

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"username":"admin","password":"wrong"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let stored = db.get_auth_credentials().unwrap().unwrap();
    assert_eq!(stored.password_hash, argon2_hash);
    assert_eq!(auth_cache.snapshot().unwrap(), original);
}

#[tokio::test]
async fn login_handler_wrong_username_with_valid_password_is_unauthorized() {
    let _turn = login_turn().await;
    let db = Database::open_in_memory().unwrap();
    let argon2_hash = hash_password(&test_password()).unwrap();
    db.set_auth_credentials("admin", &argon2_hash).unwrap();
    let auth_cache = LoginAuthCache::from_credentials(
        db.get_auth_credentials().unwrap(),
        &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
    );
    let original = auth_cache.snapshot().unwrap();
    let app = auth_test_router(db.clone(), auth_cache.clone());

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(login_body("not-admin", &test_password()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let stored = db.get_auth_credentials().unwrap().unwrap();
    assert_eq!(stored.password_hash, argon2_hash);
    assert_eq!(auth_cache.snapshot().unwrap(), original);
}

#[tokio::test]
async fn login_handler_rate_limits_repeated_failures() {
    let _turn = login_turn().await;
    let db = Database::open_in_memory().unwrap();
    let argon2_hash = hash_password(&test_password()).unwrap();
    db.set_auth_credentials("admin", &argon2_hash).unwrap();
    let auth_cache = LoginAuthCache::from_credentials(
        db.get_auth_credentials().unwrap(),
        &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
    );
    let app = auth_test_router(db, auth_cache);

    for _ in 0..auth::LOGIN_MAX_FAILURES {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"username":"admin","password":"wrong"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    let throttled_wrong = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"username":"admin","password":"wrong"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(throttled_wrong.status(), StatusCode::TOO_MANY_REQUESTS);

    let throttled_correct = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(login_body("admin", &test_password()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(throttled_correct.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn login_handler_malformed_hash_fails_cleanly() {
    let _turn = login_turn().await;
    let db = Database::open_in_memory().unwrap();
    db.set_auth_credentials("admin", "not-a-phc-hash").unwrap();
    let auth_cache = LoginAuthCache::from_credentials(
        db.get_auth_credentials().unwrap(),
        &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
    );
    let original = auth_cache.snapshot().unwrap();
    let app = auth_test_router(db.clone(), auth_cache.clone());

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(login_body("admin", &test_password()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let stored = db.get_auth_credentials().unwrap().unwrap();
    assert_eq!(stored.password_hash, "not-a-phc-hash");
    assert_eq!(auth_cache.snapshot().unwrap(), original);
}

#[tokio::test]
async fn auth_status_handler_uses_cached_auth_state() {
    let db = Database::open_in_memory().unwrap();
    let password_hash = hash_password(&test_password()).unwrap();
    let auth_cache = LoginAuthCache::default();
    let auth = CachedLoginAuth::new(
        "admin",
        password_hash,
        &weaver_server_core::auth::SigningKeys::derive(
            &weaver_server_core::persistence::encryption::EncryptionKey::generate(),
        )
        .unwrap(),
    );
    let token = jwt::create_jwt("admin", &auth.jwt_secret, JWT_TTL_SECS);
    auth_cache.replace(Some(auth));
    let app = auth_test_router(db, auth_cache);

    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/auth/status")
                .header(header::COOKIE, format!("weaver_jwt={token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["enabled"], true);
    assert_eq!(payload["authenticated"], true);
}

#[tokio::test]
async fn a_trusted_network_is_not_signed_in_once_a_login_exists() {
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    security.apply_stored_trust(Some("login_required"), None);
    security.set_trusted_cidrs(vec!["192.168.1.0/24".parse().unwrap()]);
    let lan_browser = "192.168.1.20:49152";

    let before_login = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        security.clone(),
        lan_browser,
    ))
    .await;
    assert_eq!(before_login["enabled"], false);
    assert_eq!(before_login["authenticated"], true);

    let auth_cache = LoginAuthCache::default();
    auth_cache.replace(Some(CachedLoginAuth::new(
        "admin",
        "not-a-phc-hash",
        &weaver_server_core::auth::SigningKeys::derive(
            &weaver_server_core::persistence::encryption::EncryptionKey::generate(),
        )
        .unwrap(),
    )));
    let after_login = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        auth_cache,
        security,
        lan_browser,
    ))
    .await;
    assert_eq!(after_login["enabled"], true);
    assert_eq!(after_login["authenticated"], false);
}

#[tokio::test]
async fn auth_status_describes_the_deployment_only_while_setup_is_pending() {
    let payload = auth_status_payload(auth_status_test_router(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        weaver_server_core::security::RuntimeSecurityConfig::default(),
    ))
    .await;

    let members: Vec<_> = payload.as_object().unwrap().keys().collect();
    assert_eq!(
        members,
        [
            "enabled",
            "authenticatedAccess",
            "authenticated",
            "deviceSession",
            "pairing",
            "setupRequired",
            "appearance",
            "oidc",
            "passwordLogin",
            "passkey",
            "setup",
        ]
    );
    assert_eq!(payload["setupRequired"], true);
    assert_eq!(payload["setup"]["bindEditable"], true);
    let deployment = payload["setup"]["deployment"].as_str().unwrap();
    assert!(
        ["native", "docker", "container"].contains(&deployment),
        "{deployment}"
    );

    // An environment-pinned address is reported as unaskable rather than asked
    // and then ignored.
    let security = {
        let mut security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.bind_address_source = weaver_server_core::security::BindAddressSource::Environment;
        security
    };
    let payload = auth_status_payload(auth_status_test_router(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        security,
    ))
    .await;
    assert_eq!(payload["setup"]["bindEditable"], false);
}

#[tokio::test]
async fn auth_status_omits_the_setup_facts_once_setup_cannot_run() {
    let db = Database::open_in_memory().unwrap();
    let auth_cache = LoginAuthCache::default();
    auth_cache.replace(Some(CachedLoginAuth::new(
        "admin",
        hash_password(&test_password()).unwrap(),
        &weaver_server_core::auth::SigningKeys::derive(
            &weaver_server_core::persistence::encryption::EncryptionKey::generate(),
        )
        .unwrap(),
    )));
    let payload = auth_status_payload(auth_status_test_router(
        db,
        auth_cache,
        weaver_server_core::security::RuntimeSecurityConfig::default(),
    ))
    .await;

    assert_eq!(payload["setupRequired"], false);
    assert!(payload.get("setup").is_none());

    // No credentials, but a peer the operator already trusts: the app renders,
    // so there is no wizard to inform either.
    let security = {
        let security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
        security
    };
    let payload = auth_status_payload(auth_status_test_router(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        security,
    ))
    .await;

    assert_eq!(payload["setupRequired"], false);
    assert!(payload.get("setup").is_none());
}

#[tokio::test]
async fn a_configured_no_login_instance_never_asks_an_outside_browser_to_set_up() {
    // The Loop-1 pin. A no-login install with a widened bind has no
    // credentials and trusts nothing but loopback, so every other browser sees
    // exactly what a fresh install looks like — and used to be handed a wizard
    // whose endpoint refuses it, on every visit, forever. Setup is offered to
    // exactly the peers that could complete it: loopback. An outside browser
    // never gets it, configured or not — the entry page tells it where setup
    // runs instead.
    let lan_browser = "192.168.1.20:49152";

    let fresh_loopback = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        weaver_server_core::security::RuntimeSecurityConfig::default(),
        "127.0.0.1:49152",
    ))
    .await;
    assert_eq!(fresh_loopback["setupRequired"], true);
    assert!(fresh_loopback.get("setup").is_some());

    let fresh_lan = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        weaver_server_core::security::RuntimeSecurityConfig::default(),
        lan_browser,
    ))
    .await;
    assert_eq!(
        fresh_lan["setupRequired"], false,
        "a peer the wizard endpoint would refuse must not be told to run it"
    );
    assert!(fresh_lan.get("setup").is_none());

    let configured = {
        let security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.apply_stored_trust(Some("no_login"), None);
        security
    };
    let payload = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        configured,
        lan_browser,
    ))
    .await;

    assert_eq!(payload["setupRequired"], false);
    assert_eq!(payload["authenticated"], false);
    // And the deployment facts stay unspoken: this endpoint is
    // unauthenticated, and there is no wizard left to inform.
    assert!(payload.get("setup").is_none());
}

#[tokio::test]
async fn configured_missing_credentials_does_not_offer_setup_without_explicit_reset() {
    // Recovery is armed only by startup after WEAVER_RESET_LOGIN. A test that
    // supplies just the configured, credential-less state must fail closed.
    let security = weaver_server_core::security::RuntimeSecurityConfig::default();
    security.apply_stored_trust(Some("login_required"), None);
    assert!(security.security_configured());

    let payload = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        security,
        "127.0.0.1:49152",
    ))
    .await;

    assert_eq!(payload["setupRequired"], false);
    assert!(payload.get("setup").is_none());
}

#[tokio::test]
async fn an_env_pinned_deployment_never_asks_an_outside_browser_to_set_up() {
    // Loop 2's other half: `WEAVER_TRUSTED_CIDRS` declares the policy in the
    // deployment, so a browser outside those networks has nothing to complete.
    let security = {
        let mut security = weaver_server_core::security::RuntimeSecurityConfig::default();
        security.trust_env_pinned = true;
        security.set_trusted_cidrs(vec!["10.0.0.0/8".parse().unwrap()]);
        security.apply_stored_trust(None, None);
        security
    };
    let payload = auth_status_payload(auth_status_test_router_from_peer(
        Database::open_in_memory().unwrap(),
        LoginAuthCache::default(),
        security,
        "192.168.1.20:49152",
    ))
    .await;

    assert_eq!(payload["setupRequired"], false);
    assert!(payload.get("setup").is_none());
}

#[tokio::test]
async fn job_nzb_download_handler_returns_uncompressed_history_nzb() {
    let db = Database::open_in_memory().unwrap();
    let handle = test_scheduler_handle();
    let xml = minimal_nzb("Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR");
    let nzb_zstd = weaver_server_core::ingest::compress_nzb_bytes(xml.as_bytes()).unwrap();
    db.create_active_job(&weaver_server_core::ActiveJob {
        job_id: JobId(10_000),
        nzb_hash: weaver_server_core::ingest::hash_persisted_nzb_bytes(&nzb_zstd),
        nzb_path: std::path::PathBuf::from("Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR.nzb"),
        nzb_zstd,
        output_dir: Location::local(std::path::PathBuf::from("/tmp/weaver-http-test")),
        created_at: 1_700_000_000,
        category: Some("tv".to_string()),
        metadata: vec![],
        status: weaver_server_core::jobs::model::ActiveStatus::Queued,
        download_state: weaver_server_core::jobs::model::DownloadState::Queued,
        post_state: weaver_server_core::jobs::model::PostState::Idle,
        run_state: weaver_server_core::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    })
    .unwrap();
    db.archive_job(
        JobId(10_000),
        &weaver_server_core::JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: weaver_server_core::Protocol::Nzb,
            job_id: 10_000,
            job_hash: None,
            name: "Silver Horizon".to_string(),
            status: HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 123,
            downloaded_bytes: 123,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: Some("tv".to_string()),
            output_dir: None,
            nzb_path: Some("Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR.nzb".to_string()),
            created_at: 1_700_000_000,
            completed_at: 1_700_000_100,
            metadata: [(
                weaver_server_core::ingest::ORIGINAL_TITLE_METADATA_KEY.to_string(),
                "Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR".to_string(),
            )]
            .into(),
            server_attribution: None,
            archived_at: None,
        },
    )
    .unwrap();
    let app = job_nzb_test_router(db, handle.handle.clone());

    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/jobs/10000/nzb")
                .header(header::AUTHORIZATION, "Bearer session-token")
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/x-nzb")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|value| value.to_str().ok()),
        Some("attachment; filename=\"Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR.nzb\"")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(xml.len().to_string().as_str())
    );
    assert!(response.headers().get(header::CONTENT_ENCODING).is_none());

    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body, Bytes::from(xml));
}

#[tokio::test]
async fn job_output_file_download_handler_streams_history_file() {
    let db = Database::open_in_memory().unwrap();
    let handle = test_scheduler_handle();
    let temp_dir = tempfile::tempdir().unwrap();
    let output_dir = temp_dir.path().join("job-output");
    std::fs::create_dir_all(&output_dir).unwrap();
    let file_path = output_dir.join("episode-01.mkv");
    std::fs::write(&file_path, b"video-bytes").unwrap();
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 10_001,
        job_hash: None,
        name: "Silver Horizon".to_string(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".to_string()),
        output_dir: Some(output_dir.display().to_string()),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    let app = job_nzb_test_router(db, handle.handle.clone());

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/10001/output-file")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::ACCEPT_ENCODING, "gzip")
                .header(header::AUTHORIZATION, "Bearer session-token")
                .body(Body::from(format!("path={}", file_path.display())))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|value| value.to_str().ok()),
        Some("attachment; filename=\"episode-01.mkv\"")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some("11")
    );
    assert!(response.headers().get(header::CONTENT_ENCODING).is_none());
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body, Bytes::from_static(b"video-bytes"));
}

// A finished job's folder replaced by a link to another folder gives out
// nothing of that folder, by a name in it or by its whole path.
#[cfg(unix)]
#[tokio::test]
async fn a_job_folder_replaced_by_a_link_gives_out_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let job = dir.path().join("complete/Job");
    let private = dir.path().join("config");
    std::fs::create_dir_all(&job).unwrap();
    std::fs::create_dir_all(&private).unwrap();
    std::fs::write(private.join("encryption.key"), b"private").unwrap();
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_dir: Some(job.display().to_string()),
        ..nzbget_history_row(10_003, HistoryStatus::Complete, 1_700_000_100, None)
    })
    .unwrap();
    std::fs::remove_dir(&job).unwrap();
    std::os::unix::fs::symlink(&private, &job).unwrap();
    let handle = test_scheduler_handle();
    let app = job_nzb_test_router(db, handle.handle.clone());
    for path in [
        "encryption.key".to_owned(),
        job.join("encryption.key").display().to_string(),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::post("/api/jobs/10003/output-file")
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .header(header::AUTHORIZATION, "Bearer session-token")
                    .body(Body::from(format!("path={path}")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
}

// A finished job's file is asked for by name or by the path a listing gave,
// and nothing outside the job's folder is given.
async fn a_job_file_downloads(root: Location) {
    let job = root.join("Job");
    let whole = job.join("episode-01.mkv");
    let outside = root.join("other.mkv");
    let puts = [whole.clone(), outside.clone()];
    Disk::local()
        .run(move |disk| {
            disk.create_dir_all_blocking(&puts[0].parent().unwrap())?;
            puts.iter()
                .try_for_each(|at| disk.write_blocking(at, b"video-bytes"))
        })
        .await
        .unwrap();
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 10_002,
        job_hash: None,
        name: "Silver Horizon".to_string(),
        status: weaver_server_core::jobs::model::HistoryStatus::Complete,
        error_message: None,
        total_bytes: 11,
        downloaded_bytes: 11,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_share: None,
        failure: None,
        failure_cause: None,
        output_dir: Some(job.to_string()),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    let handle = test_scheduler_handle();
    let app = job_nzb_test_router(db, handle.handle.clone());
    let ask = |path: String| {
        app.clone().oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/jobs/10002/output-file")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::AUTHORIZATION, "Bearer session-token")
                .body(Body::from(format!("path={path}")))
                .unwrap(),
        )
    };
    for path in ["episode-01.mkv".to_owned(), whole.to_string()] {
        let response = ask(path.clone()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "11");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body, Bytes::from_static(b"video-bytes"), "{path}");
    }
    for path in [
        "../other.mkv".to_owned(),
        outside.to_string(),
        "missing.mkv".to_owned(),
    ] {
        let response = ask(path.clone()).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn a_job_file_here_downloads() {
    let dir = tempfile::tempdir().unwrap();
    a_job_file_downloads(Location::local(dir.path())).await;
}

#[tokio::test]
async fn a_job_file_on_a_share_downloads() {
    let share = weaver_server_disk::store::test_shares::TestShare::installed(1 << 20);
    a_job_file_downloads(share.root().clone()).await;
}

#[tokio::test]
async fn loadextensions_reports_all_declared_kinds_and_event_metadata() {
    let db = Database::open_in_memory().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = db
        .initialize_post_processing_script_directory(temp.path(), None)
        .unwrap();
    let package = root.join("events");
    std::fs::create_dir(&package).unwrap();
    std::fs::write(package.join("run.sh"), "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::write(
        package.join("manifest.json"),
        serde_json::json!({
        "name": "events", "main": "run.sh", "kind": "POST-PROCESSING/QUEUE/SCAN/SCHEDULER/FEED",
        "displayName": "Events", "version": "1.0", "author": "Test fixture",
        "homepage": "https://example.invalid", "license": "MIT", "about": "Event declarations",
        "description": [], "requirements": [], "options": [],
            "queueEvents": "NZB_DOWNLOADED,NZB_DELETED", "taskTime": "*:30;04:15"
        })
        .to_string(),
    )
    .unwrap();
    let key = test_password();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        api_key_cache(&key, CallerScope::Admin),
    );
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, basic_auth(&key))
                .body(Body::from(
                    serde_json::json!({"method": "loadextensions", "params": [true]}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let payload: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(payload["error"].is_null(), "{payload}");
    let scripts = payload["result"].as_array().unwrap();
    assert_eq!(scripts.len(), 1);
    let script = &scripts[0];
    for key in [
        "PostScript",
        "QueueScript",
        "ScanScript",
        "SchedulerScript",
        "FeedScript",
    ] {
        assert_eq!(script[key], true, "{key}");
    }
    assert_eq!(script["QueueEvents"], "NZB_DOWNLOADED,NZB_DELETED");
    assert_eq!(script["TaskTime"], "*:30;04:15");
}

fn history_ids(entries: &serde_json::Value) -> Vec<u64> {
    entries
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["NZBID"].as_u64().unwrap())
        .collect()
}

#[tokio::test]
async fn nzbget_hidden_history_does_not_consume_the_visible_page() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(1, HistoryStatus::Failed, 1, None))
        .unwrap();
    for id in 2..=1001 {
        db.insert_job_history(&nzbget_history_row(
            id,
            HistoryStatus::Complete,
            id as i64,
            None,
        ))
        .unwrap();
        db.set_nzbget_history_hidden(id, true).unwrap();
    }
    // A hidden row still in the scheduler must not reappear as a memory-only item.
    let hidden_job = nzbget_test_job(
        1001,
        JobStatus::Complete,
        weaver_server_core::DownloadState::Complete,
        123,
        123,
        vec![],
    );
    let app = nzbget_test_router(
        db.clone(),
        scheduler_handle_with_jobs(vec![hidden_job]).await,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let visible = rpc_result(app.clone(), "history", serde_json::json!([false])).await;
    assert_eq!(history_ids(&visible), [1]);
    let all = rpc_result(app, "history", serde_json::json!([true])).await;
    assert_eq!(all.as_array().unwrap().len(), 1000);
    assert!(!history_ids(&all).contains(&1));
    // Visibility changes neither retained history nor duplicate-check data.
    assert_eq!(db.count_job_history(&Default::default()).unwrap(), 1001);
}

#[tokio::test]
async fn nzbget_history_delete_hides_the_row_and_final_delete_erases_it() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        501,
        HistoryStatus::Complete,
        1_700_000_100,
        None,
    ))
    .unwrap();
    db.insert_job_history(&nzbget_history_row(
        502,
        HistoryStatus::Complete,
        1_700_000_200,
        None,
    ))
    .unwrap();
    let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let app = nzbget_test_router(
        db.clone(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // Sonarr removes an imported item with the pre-v13 shape and a scalar id.
    let hidden = rpc_result(
        app.clone(),
        "editqueue",
        serde_json::json!(["HistoryDelete", 0, "", 501]),
    )
    .await;
    assert_eq!(hidden, true);

    // The default listing and history(false) leave the hidden row out.
    for params in [serde_json::json!([]), serde_json::json!([false])] {
        let entries = rpc_result(app.clone(), "history", params).await;
        assert_eq!(history_ids(&entries), vec![502]);
    }
    // history(true) lists it as a duplicate-check entry.
    let entries = rpc_result(app.clone(), "history", serde_json::json!([true])).await;
    let mut ids = history_ids(&entries);
    ids.sort_unstable();
    assert_eq!(ids, vec![501, 502]);
    let hidden_entry = entries
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["NZBID"] == 501)
        .unwrap();
    assert_eq!(hidden_entry["Kind"], "DUP");
    // The row is kept for history(true) and duplicate checks.
    assert!(db.get_job_history(501).unwrap().is_some());

    // HistoryFinalDelete, in the v13+ shape, erases the row outright.
    let erased = rpc_result(
        app.clone(),
        "editqueue",
        serde_json::json!(["HistoryFinalDelete", "", [501]]),
    )
    .await;
    assert_eq!(erased, true);
    assert!(db.get_job_history(501).unwrap().is_none());
    let entries = rpc_result(app.clone(), "history", serde_json::json!([true])).await;
    assert_eq!(history_ids(&entries), vec![502]);

    // An id with no history row reports failure instead of hiding nothing.
    let missing = rpc_result(
        app,
        "editqueue",
        serde_json::json!(["HistoryDelete", 0, "", 999]),
    )
    .await;
    assert_eq!(missing, false);
}

// An Arr's "Remove Completed" sends a non-final HistoryDelete. NZBGet keeps
// the entry as a hidden duplicate and its own history view stops showing it;
// the facade leaves it out of history the same way. Weaver keeps the job in
// its own history: every listing and count still shows it.
#[tokio::test]
async fn nzbget_history_delete_keeps_the_row_on_weavers_history_listings() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        801,
        HistoryStatus::Complete,
        1_700_000_100,
        None,
    ))
    .unwrap();
    db.insert_job_history(&nzbget_history_row(
        802,
        HistoryStatus::Complete,
        1_700_000_200,
        None,
    ))
    .unwrap();
    let queue = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let handle = queue.handle.clone();
    let app = nzbget_test_router(
        db.clone(),
        queue,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let hidden = rpc_result(
        app.clone(),
        "editqueue",
        serde_json::json!(["HistoryDelete", 0, "", 801]),
    )
    .await;
    assert_eq!(hidden, true);

    let schema = graphql_turbo::Schema::build(
        weaver_server_api::QueryRoot::default(),
        weaver_server_api::MutationRoot::default(),
        weaver_server_api::SubscriptionRoot::default(),
    )
    .data(db.clone())
    .data(handle)
    .finish()
    .unwrap();
    let query = |text: &str| {
        let request = graphql_turbo::Request::new(text).data(CallerScope::Local);
        let schema = schema.clone();
        async move {
            let response = schema.execute(request).await;
            assert!(response.errors.is_empty(), "{:?}", response.errors);
            serde_json::to_value(&response.data).unwrap()
        }
    };
    let ids = |items: &serde_json::Value| {
        items
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"].as_u64().unwrap())
            .collect::<Vec<_>>()
    };

    let data = query("{ historyItems { id } historyItemsCount }").await;
    assert_eq!(ids(&data["historyItems"]), vec![802, 801]);
    assert_eq!(data["historyItemsCount"], 2);
    // Both page paths: the SQL one, and the Rust one a category facet takes.
    for input in [
        "{ pageIndex: 0, pageSize: 25 }",
        r#"{ pageIndex: 0, pageSize: 25, categories: ["tv"] }"#,
    ] {
        let data = query(&format!(
            "{{ historyPage(input: {input}) {{ items {{ id }} totalCount \
             counts {{ all success failure }} categoryCounts {{ category count }} }} }}"
        ))
        .await;
        let page = &data["historyPage"];
        assert_eq!(ids(&page["items"]), vec![802, 801], "{input}");
        assert_eq!(page["totalCount"], 2, "{input}");
        assert_eq!(
            page["counts"],
            serde_json::json!({ "all": 2, "success": 2, "failure": 0 }),
            "{input}"
        );
        assert_eq!(
            page["categoryCounts"],
            serde_json::json!([{ "category": "tv", "count": 2 }]),
            "{input}"
        );
    }

    // The facade's own poll leaves it out; history(true) lists both, the
    // hidden one as DUP.
    let entries = rpc_result(app.clone(), "history", serde_json::json!([])).await;
    assert_eq!(history_ids(&entries), vec![802]);
    let entries = rpc_result(app, "history", serde_json::json!([true])).await;
    let mut listed = history_ids(&entries);
    listed.sort_unstable();
    assert_eq!(listed, vec![801, 802]);
}

#[tokio::test]
async fn nzbget_history_delete_survives_reopening_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("weaver.db");
    {
        let db = Database::open(&path).unwrap();
        db.insert_job_history(&nzbget_history_row(
            601,
            HistoryStatus::Complete,
            1_700_000_100,
            None,
        ))
        .unwrap();
        let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
        let app = nzbget_test_router(
            db,
            handle,
            test_config(),
            api_key_cache("control-key", CallerScope::Control),
        );
        let hidden = rpc_result(
            app,
            "editqueue",
            serde_json::json!(["HistoryDelete", 0, "", 601]),
        )
        .await;
        assert_eq!(hidden, true);
    }
    let db = Database::open(&path).unwrap();
    let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let app = nzbget_test_router(
        db,
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let entries = rpc_result(app.clone(), "history", serde_json::json!([])).await;
    assert!(history_ids(&entries).is_empty());
    let entries = rpc_result(app, "history", serde_json::json!([true])).await;
    assert_eq!(history_ids(&entries), vec![601]);
}

// The facade and the GraphQL schema over one database and one running
// pipeline, with the history worker running as production has it.
struct ArchiveServer {
    app: Router,
    schema: weaver_server_api::WeaverSchema,
    db: Database,
    intermediate: std::path::PathBuf,
    complete: std::path::PathBuf,
    _root: tempfile::TempDir,
}

async fn archive_server_with(spawn_history_delete_worker: bool) -> ArchiveServer {
    let root = tempfile::tempdir().unwrap();
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(weaver_server_core::persistence::encryption::EncryptionKey::generate());
    let config = test_config();
    config.write().await.data_dir = root.path().to_string_lossy().into_owned();
    // Named whole, so the folder is spelled here as the pipeline spells it:
    // a working folder's marker is bound to its path as written.
    let intermediate = root.path().join("intermediate");
    config.write().await.intermediate_dir = Some(intermediate.to_string_lossy().into_owned());
    let complete = root.path().join("complete");
    std::fs::create_dir_all(&intermediate).unwrap();
    std::fs::create_dir_all(complete.join("tv")).unwrap();
    let (mut pipeline, handle, state) =
        weaver_server_core::pipeline::test_support::idle_pipeline(db.clone(), config.clone()).await;
    tokio::spawn(async move { pipeline.run().await });
    let queue = TestQueue {
        handle: handle.clone(),
        state: state.clone(),
    };
    let server_transfer_policy = Arc::new(
        weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry::new(
            db.clone(),
            &[],
        )
        .unwrap(),
    );
    let proxies = weaver_server_core::proxies::ProxyRuntime::new(
        db.clone(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    handle.set_proxy_runtime(proxies.clone());
    let update_check =
        weaver_server_core::update_check::UpdateCheckService::new(db.clone(), proxies.clone());
    let application_upgrade =
        weaver_server_core::application_upgrade::ApplicationUpgradeService::new(
            db.clone(),
            update_check.clone(),
            root.path(),
            weaver_server_core::application_upgrade::collect_installation_assessment(),
            None,
            proxies,
        );
    use weaver_server_core::runtime::system_profile as sp;
    let schema = weaver_server_api::build_schema(weaver_server_api::SchemaContext {
        handle: handle.clone(),
        pipeline_state: state,
        scheduled_resume: weaver_server_api::ScheduledResumeCoordinator::new(
            db.clone(),
            handle.clone(),
        ),
        config: config.clone(),
        db: db.clone(),
        server_transfer_policy,
        auth_cache: LoginAuthCache::from_credentials(
            None,
            &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
        ),
        api_key_cache: ApiKeyCache::default(),
        appearance: Default::default(),
        dismissed_confirmations: Default::default(),
        security: weaver_server_core::security::RuntimeSecurityConfig::default(),
        rss: weaver_server_api::RssService::new(handle.clone(), config.clone(), db.clone()),
        watch_folder: weaver_server_core::watch_folder::WatchFolderService::new(
            db.clone(),
            handle.clone(),
            config.clone(),
        ),
        update_check,
        application_upgrade,
        schedules: Arc::new(RwLock::new(vec![])),
        log_buffer: weaver_server_core::runtime::log_buffer::LogRingBuffer::with_default_capacity(),
        system_runtime: weaver_server_api::SystemRuntimeContext {
            profile: Arc::new(std::sync::RwLock::new(sp::SystemProfile {
                cpu: sp::CpuProfile {
                    physical_cores: 4,
                    logical_cores: 8,
                    simd: sp::SimdSupport::default(),
                    cgroup_limit: None,
                },
                memory: sp::MemoryProfile {
                    total_bytes: 8 << 30,
                    available_bytes: 4 << 30,
                    cgroup_limit: None,
                    guessed: false,
                },
                disk: sp::DiskProfile {
                    storage_class: sp::StorageClass::Unknown,
                    filesystem: sp::FilesystemType::Unknown(String::new()),
                    sequential_write_mbps: 0.0,
                    random_read_iops: 0.0,
                    same_filesystem: true,
                },
            })),
            started_at: std::time::Instant::now(),
        },
        nntp_pool: None,
        spawn_history_delete_worker,
        post_processing_executor: None,
        torrents: None,
        torrent_availability: weaver_server_core::torrents::TorrentAvailability::AVAILABLE,
        usage_recorder: None,
        vpn_accounts: None,
        script_runtimes: None,
        posting: None,
        torrent_create: None,
        rules: None,
        oidc_sign_in: None,
        webhooks: None,
    })
    .unwrap();
    let app = nzbget_test_router(
        db.clone(),
        queue,
        config,
        api_key_cache("control-key", CallerScope::Control),
    );
    ArchiveServer {
        app,
        schema,
        db,
        intermediate,
        complete,
        _root: root,
    }
}

async fn archive_server() -> ArchiveServer {
    archive_server_with(true).await
}

impl ArchiveServer {
    // A finished job whose output folder Weaver made, holding one file.
    fn owned_output(&self, job_id: u64, status: HistoryStatus) -> std::path::PathBuf {
        let mut row = nzbget_history_row(job_id, status, 1_700_000_000 + job_id as i64, None);
        let dir = self.complete.join("tv").join(&row.name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("episode.mkv"), b"episode").unwrap();
        weaver_server_core::jobs::working_dir::mark_weaver_owned_output_dir(
            &Location::local(&dir),
            JobId(job_id),
        )
        .unwrap();
        row.output_dir = Some(dir.to_string_lossy().into_owned());
        self.db.insert_job_history(&row).unwrap();
        dir
    }

    // A failed job that kept its working folder, and recorded no output.
    fn failed_working_dir(&self, job_id: u64) -> std::path::PathBuf {
        let mut row = nzbget_history_row(
            job_id,
            HistoryStatus::Failed,
            1_700_000_000 + job_id as i64,
            None,
        );
        row.output_dir = None;
        let dir = weaver_server_core::jobs::working_dir::compute_working_dir(
            &Location::local(&self.intermediate),
            JobId(job_id),
            &row.name,
        );
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("episode.part01.rar"), b"part").unwrap();
        weaver_server_core::jobs::working_dir::mark_weaver_owned_working_dir(
            &Location::local(&self.intermediate),
            &dir,
            JobId(job_id),
        )
        .unwrap();
        self.db.insert_job_history(&row).unwrap();
        dir.into_local().unwrap()
    }

    async fn history_delete(&self, ids: &[u64]) -> serde_json::Value {
        rpc_result(
            self.app.clone(),
            "editqueue",
            serde_json::json!(["HistoryDelete", "", ids]),
        )
        .await
    }

    // Wait until `job_id`'s history entry, on the job page's update stream,
    // passes `done`, and return the entry.
    async fn history_item_when(
        &self,
        job_id: u64,
        done: impl Fn(&serde_json::Value) -> bool,
    ) -> serde_json::Value {
        use graphql_turbo::futures_util::StreamExt;
        let request = graphql_turbo::Request::new(format!(
            "subscription {{ jobDetailUpdates(jobId: {job_id}) {{ historyItem {{ archivedAt \
             deleteOperation {{ state action archiveOutcome }} }} }} }}"
        ))
        .data(CallerScope::Read);
        let mut stream = self.schema.execute_stream(request);
        loop {
            let next = stream.next().await.expect("the stream stays open");
            assert!(next.errors.is_empty(), "{:?}", next.errors);
            let item =
                serde_json::to_value(&next.data).unwrap()["jobDetailUpdates"]["historyItem"].take();
            if done(&item) {
                return item;
            }
        }
    }

    // Wait for the worker to stamp `job_id` archived, and return the stamp.
    async fn archived(&self, job_id: u64) -> String {
        let item = self
            .history_item_when(job_id, |item| item["archivedAt"].is_string())
            .await;
        item["archivedAt"].as_str().unwrap().to_string()
    }

    // Weaver's History page as the web asks for it, and the plain listing.
    async fn weaver_history(&self) -> WeaverHistory {
        let data = self
            .graphql(
                "{ historyPage(input: { pageIndex: 0, pageSize: 25 }) { items { id name \
                 protocol displayTitle originalTitle status: state error totalBytes \
                 downloadedBytes health hasPassword category tags createdAt completedAt \
                 archivedAt deleteOperation { state locked action errorMessage \
                 archiveOutcome } } totalCount counts { all success failure } \
                 categoryCounts { category count } } \
                 historyItems { id archivedAt } historyItemsCount }",
            )
            .await;
        WeaverHistory(data)
    }

    async fn graphql(&self, query: &str) -> serde_json::Value {
        let response = self
            .schema
            .execute(graphql_turbo::Request::new(query).data(CallerScope::Local))
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(&response.data).unwrap()
    }
}

// Weaver's own history listings, as one GraphQL answer.
struct WeaverHistory(serde_json::Value);

impl WeaverHistory {
    // The History page's entry for `id`, which both listings must hold.
    fn entry(&self, id: u64) -> &serde_json::Value {
        fn listed(items: &serde_json::Value, id: u64) -> Option<&serde_json::Value> {
            items
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["id"] == id)
        }
        let plain = listed(&self.0["historyItems"], id)
            .unwrap_or_else(|| panic!("historyItems lists {id}"));
        let page = listed(&self.0["historyPage"]["items"], id)
            .unwrap_or_else(|| panic!("historyPage lists {id}"));
        assert_eq!(plain["archivedAt"], page["archivedAt"], "{id}");
        page
    }

    fn total(&self) -> u64 {
        let total = self.0["historyPage"]["totalCount"].as_u64().unwrap();
        assert_eq!(self.0["historyItemsCount"].as_u64().unwrap(), total);
        assert_eq!(
            self.0["historyPage"]["counts"]["all"].as_u64().unwrap(),
            total
        );
        total
    }
}

// Every client's HistoryDelete archives the job: the row is kept, the files
// Weaver made for it go, and neither listing a client polls shows it again,
// while history(true) and Weaver's own history still do.
#[tokio::test]
async fn nzbget_history_delete_archives_a_completed_job() {
    let server = archive_server().await;
    let output = server.owned_output(901, HistoryStatus::Complete);
    server.owned_output(902, HistoryStatus::Complete);

    assert_eq!(server.history_delete(&[901]).await, true);
    server.archived(901).await;

    assert!(!output.exists(), "the output folder Weaver made is removed");
    let row = server.db.get_job_history(901).unwrap().unwrap();
    assert!(row.archived_at.is_some());
    assert_eq!(row.status, HistoryStatus::Complete);
    // The next poll, in either shape, leaves it out.
    for params in [serde_json::json!([]), serde_json::json!([false])] {
        let entries = rpc_result(server.app.clone(), "history", params).await;
        assert_eq!(history_ids(&entries), vec![902]);
    }
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([true])).await;
    let entry = entries
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["NZBID"] == 901)
        .expect("history(true) still lists it");
    assert_eq!(entry["Kind"], "DUP");
    assert_eq!(entry["Status"], "SUCCESS/ALL");
    let item = server
        .graphql("{ historyItem(id: 901) { id archivedAt } }")
        .await;
    assert!(item["historyItem"]["archivedAt"].is_string());
    // Weaver's History lists both, the archived one stamped.
    let history = server.weaver_history().await;
    assert_eq!(history.total(), 2);
    assert!(history.entry(901)["archivedAt"].is_string());
    assert!(history.entry(901)["deleteOperation"].is_null());
    assert!(history.entry(902)["archivedAt"].is_null());
}

// An entry archived through the facade shows in Weaver's History exactly as
// one archived with Weaver's own archive action.
#[tokio::test]
async fn nzbget_history_delete_shows_like_weavers_own_archive() {
    let server = archive_server().await;
    let through_facade = server.owned_output(951, HistoryStatus::Complete);
    let through_weaver = server.owned_output(952, HistoryStatus::Complete);

    assert_eq!(server.history_delete(&[951]).await, true);
    server
        .graphql("mutation { archiveHistory(ids: [952]) { __typename } }")
        .await;
    server.archived(951).await;
    server.archived(952).await;

    assert!(!through_facade.exists());
    assert!(!through_weaver.exists());
    let history = server.weaver_history().await;
    assert_eq!(history.total(), 2);
    // Everything but the entry's own identity and times is the same.
    let shown = |id: u64| {
        let mut entry = history.entry(id).clone();
        assert!(entry["archivedAt"].is_string(), "{id}");
        for own in [
            "id",
            "name",
            "displayTitle",
            "originalTitle",
            "createdAt",
            "completedAt",
            "archivedAt",
        ] {
            entry.as_object_mut().unwrap().remove(own);
        }
        entry
    };
    assert_eq!(shown(951), shown(952));
    // Only the facade's own poll tells them apart.
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([])).await;
    assert_eq!(history_ids(&entries), vec![952]);
}

#[tokio::test]
async fn nzbget_history_delete_archives_a_failed_job() {
    let server = archive_server().await;
    let working = server.failed_working_dir(911);

    assert_eq!(server.history_delete(&[911]).await, true);
    server.archived(911).await;

    assert!(
        !working.exists(),
        "the failed job's working folder is removed"
    );
    let row = server.db.get_job_history(911).unwrap().unwrap();
    assert_eq!(row.status, HistoryStatus::Failed);
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([])).await;
    assert!(history_ids(&entries).is_empty());
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([true])).await;
    assert_eq!(history_ids(&entries), vec![911]);
    let history = server.weaver_history().await;
    assert_eq!(history.total(), 1);
    assert!(history.entry(911)["archivedAt"].is_string());
    assert_eq!(history.entry(911)["status"], "FAILED");
}

// Sonarr and Radarr delete the output folder themselves before they send
// HistoryDelete. A folder that is already gone is done, not an error: the
// entry is stamped archived and nothing else is touched.
#[tokio::test]
async fn nzbget_history_delete_archives_a_job_whose_folder_is_already_gone() {
    let server = archive_server().await;
    let output = server.owned_output(921, HistoryStatus::Complete);
    std::fs::remove_dir_all(&output).unwrap();
    let neighbour = server.complete.join("tv").join("Someone.Elses.Release");
    std::fs::create_dir_all(&neighbour).unwrap();

    assert_eq!(server.history_delete(&[921]).await, true);
    server.archived(921).await;

    assert!(
        server
            .db
            .get_job_history(921)
            .unwrap()
            .unwrap()
            .archived_at
            .is_some()
    );
    assert!(neighbour.is_dir(), "a folder Weaver did not make stays");
    assert!(server.complete.join("tv").is_dir());
    let history = server.weaver_history().await;
    assert!(history.entry(921)["archivedAt"].is_string());
}

// When the folder that held the output is gone too, the drive may be
// unmounted, so the archive fails rather than calling the files removed. The
// row is kept, hidden from the client's poll, shown in Weaver unstamped with
// the failed archive on it.
#[tokio::test]
async fn nzbget_history_delete_keeps_a_job_whose_parent_folder_is_gone() {
    let server = archive_server().await;
    let output = server.owned_output(941, HistoryStatus::Complete);
    std::fs::remove_dir_all(output.parent().unwrap()).unwrap();

    assert_eq!(server.history_delete(&[941]).await, true);
    let item = server
        .history_item_when(941, |item| item["deleteOperation"]["state"] == "FAILED")
        .await;
    assert!(item["archivedAt"].is_null());
    assert_eq!(item["deleteOperation"]["action"], "ARCHIVE");

    let row = server.db.get_job_history(941).unwrap().unwrap();
    assert!(row.archived_at.is_none());
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([])).await;
    assert!(history_ids(&entries).is_empty());
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([true])).await;
    assert_eq!(history_ids(&entries), vec![941]);
    let history = server.weaver_history().await;
    assert_eq!(history.total(), 1);
    let entry = history.entry(941);
    assert!(entry["archivedAt"].is_null());
    assert_eq!(entry["deleteOperation"]["state"], "FAILED");
    assert_eq!(entry["deleteOperation"]["locked"], false);
}

// Several ids in one request: one archive operation takes them all, ids with
// no history row are passed over, and a folder Weaver did not make is left.
#[tokio::test]
async fn nzbget_history_delete_archives_a_batch_in_one_operation() {
    let server = archive_server().await;
    let completed = server.owned_output(931, HistoryStatus::Complete);
    let failed = server.failed_working_dir(932);
    let gone = server.owned_output(933, HistoryStatus::Complete);
    std::fs::remove_dir_all(&gone).unwrap();
    // A folder with no Weaver marker is not Weaver's to remove.
    let mut foreign = nzbget_history_row(934, HistoryStatus::Complete, 1_700_000_934, None);
    let foreign_dir = server.complete.join("tv").join(&foreign.name);
    std::fs::create_dir_all(&foreign_dir).unwrap();
    std::fs::write(foreign_dir.join("episode.mkv"), b"episode").unwrap();
    foreign.output_dir = Some(foreign_dir.to_string_lossy().into_owned());
    server.db.insert_job_history(&foreign).unwrap();

    assert_eq!(
        server.history_delete(&[931, 932, 999, 933, 934]).await,
        true
    );
    for id in [931, 932, 933] {
        server.archived(id).await;
    }

    assert!(!completed.exists());
    assert!(!failed.exists());
    assert!(foreign_dir.join("episode.mkv").is_file());
    assert!(
        server
            .db
            .get_job_history(934)
            .unwrap()
            .unwrap()
            .archived_at
            .is_none()
    );
    // Every row is kept and hidden from the client's poll.
    for id in [931, 932, 933, 934] {
        assert!(server.db.get_job_history(id).unwrap().is_some(), "{id}");
    }
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([])).await;
    assert!(history_ids(&entries).is_empty());
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([true])).await;
    let mut listed = history_ids(&entries);
    listed.sort_unstable();
    assert_eq!(listed, vec![931, 932, 933, 934]);
    // Weaver's History shows all four: the archived ones stamped, the one
    // whose folder was not Weaver's unstamped.
    let history = server.weaver_history().await;
    assert_eq!(history.total(), 4);
    for id in [931, 932, 933] {
        assert!(history.entry(id)["archivedAt"].is_string(), "{id}");
    }
    assert!(history.entry(934)["archivedAt"].is_null());
}

#[tokio::test]
async fn nzbget_history_reports_each_failure_cause_in_its_own_status_field() {
    use weaver_server_core::jobs::job_failure::JobFailureCode;

    let db = Database::open_in_memory().unwrap();
    // (field, value, compound status)
    let answer = |cause| match cause {
        JobFailureCode::RepairFailed => ("ParStatus", "FAILURE", "FAILURE/PAR"),
        JobFailureCode::PasswordRequired => ("UnpackStatus", "PASSWORD", "FAILURE/UNPACK"),
        JobFailureCode::DiskFull => ("UnpackStatus", "SPACE", "FAILURE/UNPACK"),
        JobFailureCode::RemovedAsDuplicate => ("DeleteStatus", "DUPE", "DELETED/DUPE"),
        JobFailureCode::ArchiveUnreadable
        | JobFailureCode::FilesDamaged
        | JobFailureCode::ExtractionLimit
        | JobFailureCode::ExtractionDeadline
        | JobFailureCode::MemoryLimit
        | JobFailureCode::UnwantedContent
        | JobFailureCode::DiskError
        | JobFailureCode::Internal => ("UnpackStatus", "FAILURE", "FAILURE/UNPACK"),
        JobFailureCode::MoveFailed
        | JobFailureCode::NameRefused
        | JobFailureCode::UnsafeDelivery
        | JobFailureCode::ShareSendFailed => ("MoveStatus", "FAILURE", "FAILURE/MOVE"),
        JobFailureCode::MissingArticles
        | JobFailureCode::CorruptArticles
        | JobFailureCode::ServersUnavailable
        | JobFailureCode::OutOfMemory
        | JobFailureCode::Shutdown
        | JobFailureCode::NzbUnreadable
        | JobFailureCode::ScriptsFailed
        | JobFailureCode::ScriptMarkedBad
        | JobFailureCode::StoreUnavailable
        | JobFailureCode::TorrentFailed
        | JobFailureCode::TorrentMetadataMissing
        | JobFailureCode::TorrentInvalid
        | JobFailureCode::TorrentConflict
        | JobFailureCode::TorrentFolderUnusable
        | JobFailureCode::TorrentTrackerFailed
        | JobFailureCode::TorrentNoRoute
        | JobFailureCode::TorrentSessionFailed
        | JobFailureCode::SecretUnreadable
        | JobFailureCode::OperatorCancelled
        | JobFailureCode::Cancelled
        | JobFailureCode::Unrecorded
        | JobFailureCode::Unclassified => ("DeleteStatus", "HEALTH", "DELETED/HEALTH"),
    };
    let cases: Vec<_> = (701..)
        .zip(JobFailureCode::ALL)
        .map(|(id, kind)| {
            let (field, value, status) = answer(*kind);
            (id, *kind, field, value, status)
        })
        .collect();
    for (id, kind, _, _, _) in &cases {
        let mut row =
            nzbget_history_row(*id, HistoryStatus::Failed, 1_700_000_000 + *id as i64, None);
        row.failure_cause = Some((*kind).into());
        db.insert_job_history(&row).unwrap();
    }
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let entries = rpc_result(app, "history", serde_json::json!([])).await;
    let fields = [
        "ParStatus",
        "UnpackStatus",
        "MoveStatus",
        "ScriptStatus",
        "DeleteStatus",
    ];
    for (id, kind, field, value, status) in cases {
        let entry = entries
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["NZBID"] == id)
            .unwrap();
        assert_eq!(entry["Status"], status, "{kind:?}");
        // Only the field for this cause carries it; the others stay NONE so
        // no client reads a stage that did not fail.
        for other in fields {
            let expected = if other == field { value } else { "NONE" };
            assert_eq!(entry[other], expected, "{kind:?} {other}");
        }
        assert_eq!(entry["Deleted"], field == "DeleteStatus", "{kind:?}");
    }
}

// A partial delivery is a failed unpack to NZBGet clients, whether the job
// is still in memory or its history row has landed.
#[tokio::test]
async fn nzbget_history_reports_a_partial_job_as_an_unpack_failure() {
    use weaver_server_core::jobs::job_failure::JobFailureCode;

    let db = Database::open_in_memory().unwrap();
    let mut kept = nzbget_history_row(802, HistoryStatus::Partial, 1_700_000_802, None);
    kept.failure_cause = Some(JobFailureCode::ArchiveUnreadable.into());
    db.insert_job_history(&kept).unwrap();
    let mut live = sample_job(801, "partial-live", JobStatus::Partial);
    live.failure_cause = Some(JobFailureCode::ArchiveUnreadable);
    (live.download_state, live.post_state, live.run_state) =
        weaver_server_core::runtime_lanes_from_status_snapshot(&live.status);
    let handle = scheduler_handle_with_jobs_and_db(vec![live], db.clone()).await;
    let app = nzbget_test_router(
        db,
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let entries = rpc_result(app, "history", serde_json::json!([])).await;
    for id in [801, 802] {
        let entry = entries
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["NZBID"] == id)
            .unwrap();
        assert_eq!(entry["Status"], "FAILURE/UNPACK", "{id}");
        assert_eq!(entry["UnpackStatus"], "FAILURE", "{id}");
        assert_eq!(entry["ParStatus"], "NONE", "{id}");
        assert_eq!(entry["DeleteStatus"], "NONE", "{id}");
    }
}

#[tokio::test]
async fn nzbget_history_reads_the_stored_cause_and_never_the_words() {
    let db = Database::open_in_memory().unwrap();
    let mut repair_cause = nzbget_history_row(711, HistoryStatus::Failed, 1_700_000_100, None);
    repair_cause.error_message = Some("set 'a': invalid password for encrypted archive".into());
    repair_cause.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::RepairFailed.into());
    repair_cause.health = 1000;
    repair_cause.failed_bytes = 0;
    db.insert_job_history(&repair_cause).unwrap();
    let mut password_cause = nzbget_history_row(712, HistoryStatus::Failed, 1_700_000_200, None);
    password_cause.error_message = Some("par2 repair failed".into());
    password_cause.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::PasswordRequired.into());
    password_cause.health = 1000;
    password_cause.failed_bytes = 0;
    db.insert_job_history(&password_cause).unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let entries = rpc_result(app, "history", serde_json::json!([])).await;
    let by_id = |id: u64| {
        entries
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["NZBID"] == id)
            .unwrap()
            .clone()
    };
    assert_eq!(by_id(711)["ParStatus"], "FAILURE");
    assert_eq!(by_id(711)["UnpackStatus"], "NONE");
    assert_eq!(by_id(711)["DeleteStatus"], "NONE");
    assert_eq!(by_id(712)["UnpackStatus"], "PASSWORD");
    assert_eq!(by_id(712)["ParStatus"], "NONE");
}

#[tokio::test]
async fn nzbget_history_reports_a_job_removed_as_a_duplicate_as_dupe() {
    use weaver_server_core::jobs::job_failure::JobFailureCode;

    let db = Database::open_in_memory().unwrap();
    let mut duplicate = nzbget_history_row(721, HistoryStatus::Cancelled, 1_700_000_100, None);
    duplicate.failure_cause = Some(JobFailureCode::RemovedAsDuplicate.into());
    db.insert_job_history(&duplicate).unwrap();
    db.insert_job_history(&nzbget_history_row(
        722,
        HistoryStatus::Cancelled,
        1_700_000_200,
        None,
    ))
    .unwrap();
    let app = nzbget_test_router(
        db,
        test_scheduler_handle(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let entries = rpc_result(app, "history", serde_json::json!([])).await;
    let by_id = |id: u64| {
        entries
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["NZBID"] == id)
            .unwrap()
            .clone()
    };
    assert_eq!(by_id(721)["DeleteStatus"], "DUPE");
    assert_eq!(by_id(721)["Status"], "DELETED/DUPE");
    assert_eq!(by_id(722)["DeleteStatus"], "MANUAL");
    assert_eq!(by_id(722)["Status"], "DELETED/MANUAL");
}

async fn send_raw(app: Router, request: Request<Body>) -> (StatusCode, String) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn json_post(uri: &str, auth: Option<&str>, method: &str) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder
        .body(Body::from(
            serde_json::json!({"method": method, "params": [], "id": 1}).to_string(),
        ))
        .unwrap()
}

fn xml_post(uri: &str, auth: Option<&str>, method: &str) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "text/xml");
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder
        .body(Body::from(format!(
            "<?xml version=\"1.0\"?><methodCall><methodName>{method}</methodName><params></params></methodCall>"
        )))
        .unwrap()
}

fn get_request(uri: &str, auth: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method("GET").uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(Body::empty()).unwrap()
}

fn facade_with_control_key() -> Router {
    nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    )
}

#[tokio::test]
async fn nzbget_answers_every_endpoint_shape_clients_use() {
    let app = facade_with_control_key();
    let basic = basic_auth("control-key");

    // JSON-RPC: trailing slash with Basic, and credentials in the path with
    // and without the slash. Path credentials need no header at all.
    for (uri, auth) in [
        ("/jsonrpc/", Some(basic.as_str())),
        ("/arr:control-key/jsonrpc", None),
        ("/arr:control-key/jsonrpc/", None),
        ("/arr:control%2Dkey/jsonrpc", None),
    ] {
        let (status, body) = send_raw(app.clone(), json_post(uri, auth, "version")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(payload["result"], "16.0-weaver", "{uri}");
    }

    // XML-RPC: the same three shapes.
    for (uri, auth) in [
        ("/xmlrpc/", Some(basic.as_str())),
        ("/arr:control-key/xmlrpc", None),
        ("/arr:control-key/xmlrpc/", None),
    ] {
        let (status, body) = send_raw(app.clone(), xml_post(uri, auth, "version")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert!(body.contains("16.0-weaver"), "{uri}: {body}");
    }

    // GET /jsonrpc/<method>, with Basic or path credentials, and positional
    // parameters from the query string.
    for (uri, auth) in [
        ("/jsonrpc/version", Some(basic.as_str())),
        ("/arr:control-key/jsonrpc/version", None),
    ] {
        let (status, body) = send_raw(app.clone(), get_request(uri, auth)).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(payload["result"], "16.0-weaver", "{uri}");
    }
    let (status, body) = send_raw(
        app.clone(),
        get_request("/jsonrpc/history?Hidden=true", Some(basic.as_str())),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(payload["result"].is_array(), "{body}");
    let (_, body) = send_raw(
        app.clone(),
        get_request("/jsonrpc/history?Hidden=maybe", Some(basic.as_str())),
    )
    .await;
    let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["error"]["code"], 2, "{body}");

    // A GET call cannot change anything, even with control credentials.
    let (status, body) = send_raw(
        app.clone(),
        get_request("/arr:control-key/jsonrpc/pausedownload", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["error"]["code"], 1, "{body}");
}

#[tokio::test]
async fn nzbget_rejects_wrong_path_credentials_without_reading_the_body() {
    let app = facade_with_control_key();
    for uri in [
        "/arr:wrong-key/jsonrpc",
        "/arr:/jsonrpc",
        "/arr:wrong-key/xmlrpc/",
    ] {
        let (_writer, reader) = tokio::io::duplex(1);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from_stream(tokio_util::io::ReaderStream::new(reader)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
    }
    let (status, body) = send_raw(app, get_request("/arr:wrong-key/jsonrpc/version", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
}

#[derive(Clone, Default)]
pub(super) struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl CapturedLogs {
    pub(super) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogs;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
async fn nzbget_path_credentials_never_reach_the_logs() {
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    tracing::info!("capture started");

    let app = facade_with_control_key();
    for request in [
        json_post("/arr:control-key/jsonrpc", None, "status"),
        json_post("/arr:wrong-secret-value/jsonrpc", None, "status"),
        xml_post("/arr:control-key/xmlrpc/", None, "listgroups"),
        get_request("/arr:control-key/jsonrpc/history?true", None),
    ] {
        let _ = send_raw(app.clone(), request).await;
    }

    let captured = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(captured.contains("capture started"));
    assert!(!captured.contains("control-key"), "{captured}");
    assert!(!captured.contains("wrong-secret-value"), "{captured}");
}

#[tokio::test]
async fn nzbget_route_shapes_coexist_with_the_rest_of_the_router() {
    // The same static and parameterised paths the production router
    // registers, merged with the facade routes. Building it must not panic,
    // and each side must still answer its own paths.
    let marker = |name: &'static str| axum::routing::get(move || async move { name });
    let app = Router::new()
        .route("/metrics", marker("metrics"))
        .route("/healthz", marker("healthz"))
        .route("/readyz", marker("readyz"))
        .merge(facade_with_control_key())
        .route("/graphql", axum::routing::post(|| async { "graphql" }))
        .route("/graphql/ws", marker("graphql-ws"))
        .route("/api/jobs/{job_id}/nzb", marker("job-nzb"))
        .route("/api/jobs/{job_id}/output-file", marker("job-output"))
        .merge(routes::build_backup_routes(1024))
        .route(
            "/api/system/restart",
            axum::routing::post(|| async { "restart" }),
        )
        .route("/api/system/diagnostics", marker("diagnostics"))
        .route("/api/auth/setup", axum::routing::post(|| async { "setup" }))
        .route("/api/login", axum::routing::post(|| async { "login" }))
        .route(
            "/api/auth/verify",
            axum::routing::post(|| async { "verify" }),
        )
        .route(
            "/api/auth/signout-all",
            axum::routing::post(|| async { "signout" }),
        )
        .route("/api/logout", axum::routing::post(|| async { "logout" }))
        .route("/api/auth/csrf", marker("csrf"))
        .route("/api/auth/status", marker("auth-status"))
        .route("/", marker("index"))
        .fallback(marker("static"));

    for (uri, expected) in [
        ("/api/jobs/7/nzb", "job-nzb"),
        ("/graphql/ws", "graphql-ws"),
        ("/api/auth/status", "auth-status"),
        ("/assets/index.js", "static"),
    ] {
        let (status, body) = send_raw(app.clone(), get_request(uri, None)).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        assert_eq!(body, expected, "{uri}");
    }
    let (status, body) = send_raw(
        app.clone(),
        json_post("/arr:control-key/jsonrpc", None, "version"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("16.0-weaver"));
    let (status, body) = send_raw(
        app,
        get_request("/jsonrpc/version", Some(&basic_auth("control-key"))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("16.0-weaver"));
}

#[tokio::test]
async fn nzbget_401_carries_a_basic_challenge() {
    let app = facade_with_control_key();
    for request in [
        json_post("/jsonrpc", None, "version"),
        json_post("/jsonrpc", Some(&basic_auth("wrong-key")), "version"),
        xml_post("/xmlrpc", None, "version"),
        xml_post("/arr:wrong-key/xmlrpc/", None, "version"),
        get_request("/jsonrpc/version", None),
    ] {
        let uri = request.uri().to_string();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
        assert_eq!(
            response.headers()[header::WWW_AUTHENTICATE],
            "Basic realm=\"weaver\"",
            "{uri}"
        );
    }

    // A 403 for a scope the key lacks is not a credentials challenge.
    let read_app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        test_scheduler_handle(),
        test_config(),
        api_key_cache("read-key", CallerScope::Read),
    );
    let response = read_app
        .oneshot(json_post(
            "/jsonrpc",
            Some("Bearer read-key"),
            "pausedownload",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(response.headers().get(header::WWW_AUTHENTICATE).is_none());
}

#[tokio::test]
async fn nzbget_basic_scheme_is_matched_case_insensitively() {
    use base64::Engine as _;

    let app = facade_with_control_key();
    let encoded = base64::engine::general_purpose::STANDARD.encode("arr:control-key");
    for scheme in ["Basic", "basic", "BASIC", "bAsIc"] {
        let auth = format!("{scheme} {encoded}");
        let (status, body) =
            send_raw(app.clone(), json_post("/jsonrpc", Some(&auth), "version")).await;
        assert_eq!(status, StatusCode::OK, "{scheme}: {body}");
        assert!(body.contains("16.0-weaver"), "{scheme}");
    }
}

fn sort_test_job(job_id: u64, name: &str, total: u64, priority: &str, created_ms: f64) -> JobInfo {
    let mut job = reorder_test_job(job_id);
    job.name = name.to_string();
    job.total_bytes = total;
    job.wanted_bytes = total;
    job.remaining_bytes = total;
    job.metadata = vec![("priority".to_string(), priority.to_string())].into();
    job.created_at_epoch_ms = created_ms;
    job
}

async fn editqueue(app: Router, params: serde_json::Value) -> serde_json::Value {
    rpc_result(app, "editqueue", params).await
}

#[tokio::test]
async fn nzbget_group_set_name_renames_the_job() {
    let handle = scheduler_handle_with_jobs(vec![reorder_test_job(1)]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let renamed = editqueue(
        app.clone(),
        serde_json::json!(["GroupSetName", "Renamed.Release.2024", [1]]),
    )
    .await;
    assert_eq!(renamed, true);
    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    assert_eq!(groups[0]["NZBName"], "Renamed.Release.2024");
    assert_eq!(
        handle.get_job(JobId(1)).unwrap().name,
        "Renamed.Release.2024"
    );

    // An empty name changes nothing.
    let refused = editqueue(app.clone(), serde_json::json!(["GroupSetName", " ", [1]])).await;
    assert_eq!(refused, false);
    let groups = rpc_result(app, "listgroups", serde_json::json!([])).await;
    assert_eq!(groups[0]["NZBName"], "Renamed.Release.2024");
}

#[tokio::test]
async fn nzbget_group_sort_orders_by_each_key_and_direction() {
    let handle = scheduler_handle_with_jobs(vec![
        sort_test_job(1, "Charlie", 300, "NORMAL", 1_000.0),
        sort_test_job(2, "alpha", 100, "LOW", 3_000.0),
        sort_test_job(3, "Bravo", 200, "HIGH", 2_000.0),
    ])
    .await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    for (param, expected) in [
        ("name+", vec![2, 3, 1]),
        ("name-", vec![1, 3, 2]),
        ("size+", vec![2, 3, 1]),
        ("size-", vec![1, 3, 2]),
        ("left+", vec![2, 3, 1]),
        ("priority+", vec![3, 1, 2]),
        ("priority-", vec![2, 1, 3]),
        ("age+", vec![2, 3, 1]),
        ("age-", vec![1, 3, 2]),
        ("category+", vec![1, 3, 2]),
    ] {
        // No ids: the whole queue is sorted.
        let sorted = editqueue(app.clone(), serde_json::json!(["GroupSort", param, []])).await;
        assert_eq!(sorted, true, "{param}");
        assert_eq!(listgroups_ids(app.clone()).await, expected, "{param}");
    }

    // With no direction a sorted queue flips.
    editqueue(app.clone(), serde_json::json!(["GroupSort", "name+", []])).await;
    editqueue(app.clone(), serde_json::json!(["GroupSort", "name", []])).await;
    assert_eq!(listgroups_ids(app.clone()).await, vec![1, 3, 2]);
    editqueue(app.clone(), serde_json::json!(["GroupSort", "name", []])).await;
    assert_eq!(listgroups_ids(app.clone()).await, vec![2, 3, 1]);

    // Listed ids are sorted within the places they hold.
    editqueue(
        app.clone(),
        serde_json::json!(["GroupSort", "size-", [2, 1]]),
    )
    .await;
    assert_eq!(listgroups_ids(app.clone()).await, vec![1, 3, 2]);

    let unknown = editqueue(app.clone(), serde_json::json!(["GroupSort", "colour", []])).await;
    assert_eq!(unknown, false);
    let missing = editqueue(app.clone(), serde_json::json!(["GroupSort", "name", [99]])).await;
    assert_eq!(missing, false);
    assert_eq!(listgroups_ids(app).await, vec![1, 3, 2]);
}

#[tokio::test]
async fn nzbget_group_move_before_and_after_land_next_to_the_anchor() {
    let handle =
        scheduler_handle_with_jobs((1..=5).map(reorder_test_job).collect::<Vec<_>>()).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let moved = editqueue(
        app.clone(),
        serde_json::json!(["GroupMoveBefore", "2", [5, 4]]),
    )
    .await;
    assert_eq!(moved, true);
    assert_eq!(listgroups_ids(app.clone()).await, vec![1, 5, 4, 2, 3]);

    // Legacy shape: the anchor id rides in Param.
    let moved = editqueue(
        app.clone(),
        serde_json::json!(["GroupMoveAfter", 0, "3", [1]]),
    )
    .await;
    assert_eq!(moved, true);
    assert_eq!(listgroups_ids(app.clone()).await, vec![5, 4, 2, 3, 1]);

    for params in [
        serde_json::json!(["GroupMoveAfter", "99", [1]]),
        serde_json::json!(["GroupMoveAfter", "nope", [1]]),
        serde_json::json!(["GroupMoveBefore", "2", [98]]),
    ] {
        assert_eq!(editqueue(app.clone(), params).await, false);
    }
    assert_eq!(listgroups_ids(app).await, vec![5, 4, 2, 3, 1]);
}

fn history_entry(entries: &serde_json::Value, id: u64) -> serde_json::Value {
    entries
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["NZBID"] == id)
        .unwrap_or_else(|| panic!("{id} missing from {entries}"))
        .clone()
}

#[tokio::test]
async fn nzbget_history_marks_are_kept_and_reported() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("weaver.db");
    let db = Database::open(&path).unwrap();
    for id in [601, 602, 603] {
        db.insert_job_history(&nzbget_history_row(
            id,
            HistoryStatus::Failed,
            1_700_000_000 + id as i64,
            None,
        ))
        .unwrap();
    }
    let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let app = nzbget_test_router(
        db.clone(),
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    for (command, id) in [
        ("HistoryMarkBad", 601),
        ("HistoryMarkGood", 602),
        ("HistoryMarkSuccess", 603),
    ] {
        assert_eq!(
            editqueue(app.clone(), serde_json::json!([command, "", [id]])).await,
            true
        );
    }
    assert_eq!(
        editqueue(
            app.clone(),
            serde_json::json!(["HistoryMarkBad", "", [699]])
        )
        .await,
        false
    );
    drop(app);
    drop(db);

    // The marks are kept on the rows.
    let db = Database::open(&path).unwrap();
    let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let app = nzbget_test_router(
        db,
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let entries = rpc_result(app, "history", serde_json::json!([])).await;
    for (id, mark, status) in [
        (601, "BAD", "FAILURE/BAD"),
        (602, "GOOD", "SUCCESS/GOOD"),
        (603, "SUCCESS", "SUCCESS/MARK"),
    ] {
        let entry = history_entry(&entries, id);
        assert_eq!(entry["MarkStatus"], mark, "{entry}");
        assert_eq!(entry["Status"], status, "{entry}");
        // What happened to the job stays in the per-stage fields.
        assert_eq!(entry["DeleteStatus"], "HEALTH", "{entry}");
    }
}

#[tokio::test]
async fn nzbget_history_rows_can_be_renamed_recategorised_and_reparameterised() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&nzbget_history_row(
        701,
        HistoryStatus::Complete,
        1_700_000_000,
        None,
    ))
    .unwrap();
    let handle = scheduler_handle_with_jobs_and_db(vec![], db.clone()).await;
    let app = nzbget_test_router(
        db.clone(),
        handle,
        tv_category_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    // Prime the parsed-row memo so the edits must refresh it.
    rpc_result(app.clone(), "history", serde_json::json!([])).await;

    for params in [
        serde_json::json!(["HistorySetName", "Edited.Release", [701]]),
        serde_json::json!(["HistorySetCategory", "sonarr", [701]]),
        serde_json::json!(["HistorySetParameter", "drone=abc-123", [701]]),
        serde_json::json!(["HistorySetParameter", "Custom=Value", [701]]),
    ] {
        assert_eq!(
            editqueue(app.clone(), params.clone()).await,
            true,
            "{params}"
        );
    }
    let entry = history_entry(
        &rpc_result(app.clone(), "history", serde_json::json!([])).await,
        701,
    );
    assert_eq!(entry["NZBName"], "Edited.Release");
    assert_eq!(entry["Category"], "sonarr");
    let parameters = entry["Parameters"].as_array().unwrap();
    assert!(
        parameters
            .iter()
            .any(|p| p["Name"] == "drone" && p["Value"] == "abc-123"),
        "{entry}"
    );
    assert!(
        parameters
            .iter()
            .any(|p| p["Name"] == "Custom" && p["Value"] == "Value"),
        "{entry}"
    );
    let row = db.get_job_history(701).unwrap().unwrap();
    assert_eq!(row.category.as_deref(), Some("TV"));

    // A finished job's password is not a stored parameter; unknown ids fail.
    for params in [
        serde_json::json!(["HistorySetParameter", "*Unpack:Password=secret", [701]]),
        serde_json::json!(["HistorySetName", "Other", [799]]),
        serde_json::json!(["HistorySetCategory", "tv", [799]]),
    ] {
        assert_eq!(
            editqueue(app.clone(), params.clone()).await,
            false,
            "{params}"
        );
    }
}

#[tokio::test]
async fn nzbget_dupe_and_park_deletes_report_how_the_job_left() {
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler_handle_with_jobs_and_db(
        vec![
            reorder_test_job(801),
            reorder_test_job(802),
            reorder_test_job(803),
        ],
        db.clone(),
    )
    .await;
    let mut events = handle.subscribe_events();
    let app = nzbget_test_router(
        db,
        handle,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    for (command, id) in [
        ("GroupDupeDelete", 801),
        ("GroupParkDelete", 802),
        ("GroupDelete", 803),
    ] {
        assert_eq!(
            editqueue(app.clone(), serde_json::json!([command, "", [id]])).await,
            true
        );
    }
    let mut pending = std::collections::BTreeSet::from([801, 802, 803]);
    while !pending.is_empty() {
        if let PipelineEvent::JobCancelled { job_id } = events.recv().await.unwrap() {
            pending.remove(&job_id.0);
        }
    }
    let entries = rpc_result(app.clone(), "history", serde_json::json!([])).await;
    for (id, delete, status) in [
        (801, "DUPE", "DELETED/DUPE"),
        (802, "MANUAL", "DELETED/MANUAL"),
        (803, "MANUAL", "DELETED/MANUAL"),
    ] {
        let entry = history_entry(&entries, id);
        assert_eq!(entry["DeleteStatus"], delete, "{entry}");
        assert_eq!(entry["Status"], status, "{entry}");
    }

    // Persisted cancellation is a restartable failure, including after cleanup.
    assert_eq!(
        editqueue(app, serde_json::json!(["HistoryRetryFailed", "", [801]])).await,
        true
    );
}

fn group_priority(groups: &serde_json::Value, id: u64) -> (i64, i64) {
    let group = history_entry(groups, id);
    (
        group["MinPriority"].as_i64().unwrap(),
        group["MaxPriority"].as_i64().unwrap(),
    )
}

#[tokio::test]
async fn nzbget_priority_reports_the_value_the_client_set() {
    use base64::Engine as _;

    let handle = scheduler_handle_with_jobs(vec![]).await;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );
    let nzb_b64 = base64::engine::general_purpose::STANDARD.encode(minimal_nzb("Priority.Release"));
    let id = rpc_result(
        app.clone(),
        "append",
        serde_json::json!([
            "Priority.Release.nzb",
            nzb_b64,
            "",
            100,
            false,
            false,
            "",
            0,
            "all",
            []
        ]),
    )
    .await
    .as_u64()
    .unwrap();
    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    assert_eq!(group_priority(&groups, id), (100, 100));

    for (param, expected, label) in [
        ("-100", -100, "LOW"),
        ("-50", -50, "LOW"),
        ("0", 0, "NORMAL"),
        ("50", 50, "HIGH"),
        ("100", 100, "HIGH"),
        ("900", 900, "HIGH"),
        ("Force", 900, "HIGH"),
        ("very low", -100, "LOW"),
    ] {
        let set = editqueue(
            app.clone(),
            serde_json::json!(["GroupSetPriority", param, [id]]),
        )
        .await;
        assert_eq!(set, true, "{param}");
        let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
        assert_eq!(group_priority(&groups, id), (expected, expected), "{param}");
        let job = handle.get_job(JobId(id)).unwrap();
        let dispatch = job
            .metadata
            .iter()
            .find(|(key, _)| key == "priority")
            .map(|(_, value)| value.as_str());
        assert_eq!(dispatch, Some(label), "{param}");
    }

    // A label changed outside the facade wins over the stored number.
    let mut metadata = handle.get_job(JobId(id)).unwrap().metadata.to_vec();
    metadata.retain(|(key, _)| key != "priority");
    metadata.push(("priority".to_string(), "HIGH".to_string()));
    handle
        .update_job(
            JobId(id),
            weaver_server_core::JobUpdate {
                metadata: weaver_server_core::FieldUpdate::Set(metadata),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let groups = rpc_result(app, "listgroups", serde_json::json!([])).await;
    assert_eq!(group_priority(&groups, id), (50, 50));
}

#[tokio::test]
async fn nzbget_reports_nothing_remaining_once_a_clean_post_has_arrived() {
    // Every wanted article has arrived; only the recovery held back until a
    // loss asks for it is left. NZBGet lists that as paused, so a client that
    // reads remaining less paused sees nothing still to come.
    let mut job = nzbget_test_job(
        98,
        JobStatus::Downloading,
        weaver_server_core::DownloadState::Downloading,
        1_000,
        870,
        vec![],
    );
    job.wanted_bytes = 900;
    job.remaining_bytes = 0;
    let app = nzbget_test_router(
        Database::open_in_memory().unwrap(),
        scheduler_handle_with_jobs(vec![job]).await,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    let group = &groups[0];
    assert_eq!(group["FileSizeLo"], 1_000);
    assert_eq!(group["RemainingSizeLo"], 100);
    assert_eq!(group["PausedSizeLo"], 100);
    assert_eq!(group["DownloadedSizeLo"], 900);
    assert_eq!(
        group["RemainingSizeMB"].as_u64().unwrap() - group["PausedSizeMB"].as_u64().unwrap(),
        0
    );

    let status = rpc_result(app, "status", serde_json::json!([])).await;
    assert_eq!(status["RemainingSizeLo"], 0);
}

#[tokio::test]
async fn nzbget_lists_every_group_and_the_files_of_a_job_past_the_queue_window() {
    // The pipeline installs the first 100 queued jobs; the rest are rows.
    const WINDOW: usize = 100;
    const QUEUED: u64 = WINDOW as u64 + 10;
    let db = Database::open_in_memory().unwrap();
    let handle =
        scheduler_handle_with_jobs_and_db((1..=QUEUED).map(reorder_test_job).collect(), db.clone())
            .await;
    let diagnostics = handle.pipeline_diagnostics().await.unwrap();
    let mut installed: Vec<u64> = diagnostics.jobs.iter().map(|job| job.job_id).collect();
    installed.sort_unstable();
    assert_eq!(installed, (1..=WINDOW as u64).collect::<Vec<_>>());
    let app = nzbget_test_router(
        db,
        handle.clone(),
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    // Every row is listed, in queue order.
    assert_eq!(
        listgroups_ids(app.clone()).await,
        (1..=QUEUED).collect::<Vec<_>>()
    );

    // The files of a job past the window come from its stored NZB.
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "listfiles", "params": [0, 0, QUEUED], "id": "files"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let files = payload["result"].as_array().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["NZBID"], QUEUED);
    assert_eq!(files[0]["Filename"], "payload.bin");

    // Neither read installed it.
    let diagnostics = handle.pipeline_diagnostics().await.unwrap();
    assert_eq!(diagnostics.jobs.len(), WINDOW);
    assert!(diagnostics.jobs.iter().all(|job| job.job_id != QUEUED));
}

// A job's archive password reaches no NZBGet answer: not a queued job's
// password or its unpack-password parameter in `listgroups`, and not a
// finished job's sealed password or parameter in `history`.
#[tokio::test]
async fn nzbget_listgroups_and_history_never_carry_a_job_password() {
    let mut job = nzbget_test_job(
        43,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        1_000,
        0,
        vec![
            ("*Unpack:Password".into(), "hunter2-queued".into()),
            ("source".into(), "api".into()),
        ],
    );
    job.password = Some("hunter2-job".into());
    let db = Database::open_in_memory().unwrap();
    let metadata = std::sync::Arc::<[(String, String)]>::from(vec![
        (
            weaver_server_core::history::attributes::VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY
                .to_string(),
            "sealed-secret".to_string(),
        ),
        (
            "*Unpack:Password".to_string(),
            "hunter2-history".to_string(),
        ),
    ]);
    db.insert_job_history(&weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        job_id: 44,
        job_hash: None,
        name: "Locked.Release".into(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".into()),
        output_dir: Some("/downloads/tv/Locked.Release".into()),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata,
        server_attribution: None,
        archived_at: None,
        protocol: weaver_server_core::Protocol::Nzb,
    })
    .unwrap();
    let app = nzbget_test_router(
        db,
        scheduler_handle_with_jobs(vec![job]).await,
        test_config(),
        api_key_cache("control-key", CallerScope::Control),
    );

    let groups = rpc_result(app.clone(), "listgroups", serde_json::json!([])).await;
    assert_eq!(groups[0]["NZBID"], 43);
    let history = rpc_result(app, "history", serde_json::json!([])).await;
    assert!(
        history
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["ID"] == 44)
    );
    for answer in [groups, history] {
        let text = answer.to_string();
        assert!(
            !text.contains("hunter2") && !text.contains("sealed-secret"),
            "{text}"
        );
        assert!(
            !text.to_ascii_lowercase().contains("unpack:password"),
            "{text}"
        );
    }
}

// Before the worker runs, one HistoryDelete of several ids has queued one
// archive operation that holds every id with a history row, and has touched
// nothing on disk.
#[tokio::test]
async fn nzbget_history_delete_queues_one_archive_for_the_whole_request() {
    let server = archive_server_with(false).await;
    let dirs = [
        server.owned_output(941, HistoryStatus::Complete),
        server.owned_output(942, HistoryStatus::Complete),
        server.failed_working_dir(943),
    ];

    assert_eq!(server.history_delete(&[941, 999, 942, 943]).await, true);

    let mut operations = Vec::new();
    for id in [941, 942, 943] {
        let item = server
            .graphql(&format!(
                "{{ historyItem(id: {id}) {{ deleteOperation {{ operationId action state }} }} }}"
            ))
            .await;
        let operation = item["historyItem"]["deleteOperation"].clone();
        assert_eq!(operation["action"], "ARCHIVE", "{id}");
        assert_eq!(operation["state"], "QUEUED", "{id}");
        operations.push(operation["operationId"].clone());
    }
    operations.dedup();
    assert_eq!(operations.len(), 1, "one archive operation for the request");
    for dir in &dirs {
        assert!(dir.is_dir(), "{}", dir.display());
    }
    let states = server.db.nzbget_history_states(&[941, 942, 943]).unwrap();
    assert!(states.values().all(|state| state.hidden));
    assert_eq!(states.len(), 3);
}

// An entry another operation holds is not archived by HistoryDelete, so it
// stays in the client's history and the client's next remove tries again.
// The answer is true when at least one entry was taken, as NZBGet answers
// true when any id it named was acted on.
#[tokio::test]
async fn nzbget_history_delete_leaves_a_busy_entry_listed() {
    let server = archive_server_with(false).await;
    let held = server.owned_output(971, HistoryStatus::Complete);
    let free = server.owned_output(972, HistoryStatus::Complete);
    // Weaver's own archive holds 971 until the worker runs it.
    server
        .graphql("mutation { archiveHistory(ids: [971]) { __typename } }")
        .await;

    assert_eq!(server.history_delete(&[971]).await, false);
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([])).await;
    let mut listed = history_ids(&entries);
    listed.sort_unstable();
    assert_eq!(listed, vec![971, 972]);

    assert_eq!(server.history_delete(&[971, 972]).await, true);
    let entries = rpc_result(server.app.clone(), "history", serde_json::json!([])).await;
    assert_eq!(history_ids(&entries), vec![971]);
    let states = server.db.nzbget_history_states(&[971, 972]).unwrap();
    assert!(!states[&971].hidden);
    assert!(states[&972].hidden);
    assert!(held.is_dir());
    assert!(free.is_dir());
}

// An item's download URL can carry the site's key: an Admin reads it whole, a
// Control key only its scheme, host and port, and the rest of the answer is
// the same for both. A Read key is refused the listing.
#[tokio::test]
async fn nzbget_feed_items_hand_their_whole_url_to_an_admin_only() {
    let db = Database::open_in_memory().unwrap();
    db.insert_rss_feed(&weaver_server_core::RssFeedRow {
        scripts: Vec::new(),
        id: 1,
        name: "feed".into(),
        url: "https://files.example/rss".into(),
        enabled: true,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: None,
        default_metadata: vec![],
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    })
    .unwrap();
    let whole = [
        Some("https://files.example:8443/get/1?apikey=s1tekey"),
        Some("magnet:?xt=urn:btih:00&tr=https%3A%2F%2Ftracker.example%2Fs1tekey%2Fannounce"),
        None,
    ];
    for (item, url) in (1_i64..).zip(whole) {
        db.insert_rss_seen_item(&weaver_server_core::RssSeenItemRow {
            feed_id: 1,
            item_id: format!("item-{item}"),
            item_title: format!("Item {item}"),
            published_at: Some(1_700_000_000 - item),
            size_bytes: Some(1),
            decision: weaver_server_core::RssSeenDecision::Ignored,
            seen_at: 1_700_000_000 - item,
            job_id: None,
            item_url: url.map(str::to_owned),
            error: None,
        })
        .unwrap();
    }
    let ask = async |scope| {
        let app = nzbget_test_router(
            db.clone(),
            test_scheduler_handle(),
            test_config(),
            api_key_cache("some-key", scope),
        );
        post_nzbget(
            app,
            serde_json::json!({"method": "viewfeed", "params": [1], "id": "feed"}),
            "Bearer some-key",
        )
        .await
    };
    // Each item's URL by its title, and the answer without them.
    let parted = |payload: &serde_json::Value| {
        let mut items = payload["result"].as_array().unwrap().clone();
        let urls = items
            .iter_mut()
            .map(|item| {
                let fields = item.as_object_mut().unwrap();
                let title = fields["Title"].as_str().unwrap().to_owned();
                let url = fields.remove("URL").unwrap();
                (title, url.as_str().unwrap().to_owned())
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        (urls.into_values().collect::<Vec<_>>(), items)
    };

    let (status, admin) = ask(CallerScope::Admin).await;
    assert_eq!(status, StatusCode::OK, "{admin}");
    let (urls, admin_items) = parted(&admin);
    assert_eq!(urls, whole.map(Option::unwrap_or_default));

    let (status, control) = ask(CallerScope::Control).await;
    assert_eq!(status, StatusCode::OK, "{control}");
    assert!(!control.to_string().contains("s1tekey"), "{control}");
    let (urls, control_items) = parted(&control);
    assert_eq!(urls, ["https://files.example:8443/…", "magnet:…", ""]);
    assert_eq!(control_items, admin_items);

    let (status, _) = ask(CallerScope::Read).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}
