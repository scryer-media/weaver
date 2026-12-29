// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Other devices at the server the Android app runs: turning them away while
// they are not allowed, and pairing one that enters the code the app shows.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension, Request};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, post};
use serde::{Deserialize, Serialize};
use weaver_server_core::auth::DevicePlatform;
use weaver_server_core::auth::pairing::{PairRefusal, PairingErrorCode, PairingService};

use super::RequestAuthContext;
use super::assets::BaseUrl;
use super::auth::{
    BrowserSessionPolicy, PAIRED_COOKIE_NAME, browser_cookie_path, browser_cookie_secure,
    canonical_browser_origin, carries_machine_credential, device_write_origin_matches,
    resolve_access_token, resolve_caller,
};
use crate::http::json_response::JsonResponse;
use weaver_server_api::refusal_code::RefusalCode;

const PAIR_BODY_LIMIT_BYTES: usize = 1024;
// The longest a browser keeps a cookie. The device's row is what ends it.
const PAIRED_COOKIE_MAX_AGE_SECS: i64 = 400 * 24 * 60 * 60;

pub(super) fn pair_route() -> MethodRouter {
    post(pair_handler).layer(DefaultBodyLimit::max(PAIR_BODY_LIMIT_BYTES))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Refusal {
    code: &'static str,
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_seconds: Option<i64>,
}

fn status(code: PairingErrorCode) -> StatusCode {
    match code {
        PairingErrorCode::OtherDevicesOff => StatusCode::FORBIDDEN,
        PairingErrorCode::WrongCode => StatusCode::UNAUTHORIZED,
        PairingErrorCode::Paused => StatusCode::TOO_MANY_REQUESTS,
        PairingErrorCode::Unavailable
        | PairingErrorCode::Closed
        | PairingErrorCode::TooManyDevices => StatusCode::CONFLICT,
        PairingErrorCode::RandomUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        PairingErrorCode::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn refused(code: PairingErrorCode, error: String, retry_after_seconds: Option<i64>) -> Response {
    let refusal = Refusal {
        code: code.as_str(),
        error,
        retry_after_seconds,
    };
    let mut response = (
        status(code),
        [(header::CACHE_CONTROL, "no-store")],
        JsonResponse(refusal),
    )
        .into_response();
    if let Some(seconds) = retry_after_seconds {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, seconds.into());
    }
    response
}

const OTHER_DEVICES_OFF: &str = "other devices are not allowed to use this Weaver";

fn other_devices_off() -> Response {
    refused(
        PairingErrorCode::OtherDevicesOff,
        OTHER_DEVICES_OFF.to_owned(),
        None,
    )
}

// The body of that refusal, for a listener beside this server.
pub(super) fn other_devices_off_json() -> Vec<u8> {
    weaver_json::to_vec(&Refusal {
        code: PairingErrorCode::OtherDevicesOff.as_str(),
        error: OTHER_DEVICES_OFF.to_owned(),
        retry_after_seconds: None,
    })
    .unwrap_or_default()
}

// Turns another device away while the app takes none. What an API key or a
// linked app's token allows is not this switch's to refuse, so those pass: a
// request that has one, the endpoint a linked app renews its token at, and
// the GraphQL socket, which is sent its key in its first message and takes no
// browser's credential from such a device. The download-client APIs, which
// take API keys alone, are mounted beside this.
pub(super) async fn refuse_other_devices(
    request_auth: Arc<RequestAuthContext>,
    base_url: BaseUrl,
    request: Request,
    next: Next,
) -> Response {
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(peer)| *peer);
    if !request_auth.security.refuses_other_device(peer) {
        return next.run(request).await;
    }
    let path = request.uri().path();
    let path = path.strip_prefix(base_url.0.as_str()).unwrap_or(path);
    if matches!(path, "/oauth/token" | "/graphql/ws")
        || has_machine_credential(&request_auth, request.headers()).await
    {
        return next.run(request).await;
    }
    other_devices_off()
}

async fn has_machine_credential(request_auth: &RequestAuthContext, headers: &HeaderMap) -> bool {
    carries_machine_credential(headers)
        && (resolve_caller(
            &request_auth.db,
            &request_auth.auth_cache,
            &request_auth.api_key_cache,
            request_auth.session_token.0.as_str(),
            &request_auth.security,
            BrowserSessionPolicy::Denied,
            headers,
        )
        .await
        .is_ok()
            || resolve_access_token(request_auth, headers).await.is_some())
}

#[derive(Deserialize)]
struct PairRequest {
    code: String,
}

async fn pair_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(pairing): Extension<Option<PairingService>>,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    headers: HeaderMap,
    body: Result<Json<PairRequest>, JsonRejection>,
) -> Response {
    let security = &request_auth.security;
    let Some(pairing) = pairing.filter(|_| security.other_devices_allowed()) else {
        return other_devices_off();
    };
    // A page of another site must not sign this browser in, and the cookie
    // would answer to this address alone anyway.
    let origin = match canonical_browser_origin(&headers) {
        Ok(origin) if device_write_origin_matches(&headers) => origin,
        Ok(_) | Err(_) => {
            return super::coded_error_response(
                StatusCode::FORBIDDEN,
                RefusalCode::InvalidBrowserRequest,
                "a single valid Origin is required",
            );
        }
    };
    let Ok(secure) = browser_cookie_secure(security, peer, &headers, &origin) else {
        return super::coded_error_response(
            StatusCode::FORBIDDEN,
            RefusalCode::InvalidProxyProtocol,
            "invalid proxy protocol header",
        );
    };
    let entered = match body {
        Ok(Json(PairRequest { code })) => code,
        Err(rejection) => {
            let status = if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return super::status_error_response(status, "a pairing code is required");
        }
    };
    let platform = DevicePlatform::from_user_agent(
        headers
            .get(header::USER_AGENT)
            .and_then(|agent| agent.to_str().ok()),
    );
    let client = security
        .resolve_client_ip(Some(peer), &headers)
        .unwrap_or_else(|| peer.ip());
    let device = match pairing
        .pair(&request_auth.db, &entered, client, platform)
        .await
    {
        Ok(device) => device,
        Err(refusal) => {
            let retry = match &refusal {
                PairRefusal::Paused { seconds } => Some(*seconds),
                PairRefusal::Storage(error) => {
                    tracing::error!(%error, "a paired device could not be stored");
                    None
                }
                PairRefusal::WrongCode
                | PairRefusal::Closed
                | PairRefusal::TooManyDevices
                | PairRefusal::RandomUnavailable
                | PairRefusal::Stopped => None,
            };
            return refused(refusal.code(), refusal.to_string(), retry);
        }
    };
    tracing::info!(
        device = device.id,
        platform = platform.code(),
        "device paired"
    );
    let path = browser_cookie_path(&base_url);
    let secure = if secure { "; Secure" } else { "" };
    let cookie = format!(
        "{PAIRED_COOKIE_NAME}={}; Path={path}; HttpOnly; SameSite=Strict; Max-Age={PAIRED_COOKIE_MAX_AGE_SECS}{secure}",
        device.token
    );
    (
        [
            (header::SET_COOKIE, cookie),
            (header::CACHE_CONTROL, "no-store".to_owned()),
        ],
        JsonResponse(weaver_json::json!({ "ok": true })),
    )
        .into_response()
}
