// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Signing in with the saved provider: the way there, the way back, and the
// provider's logout notices.
//
// Nothing here waits on the pipeline. No address Weaver sends a browser to
// carries a token, a code or a claim; a refusal carries its reason code only.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::rejection::FormRejection;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension, Form, RawQuery};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_core::auth::CachedLoginAuth;
use weaver_server_core::auth::oidc_reason::SignInReason;
use weaver_server_core::auth::oidc_sign_in::{
    Completed, FLOW_TTL_SECS, FlowMode, LogoutRefusal, OidcSignIn, Started,
};
use weaver_server_core::security::RuntimeSecurityConfig;

use super::RequestAuthContext;
use super::assets::BaseUrl;
use super::auth::{
    LoginRateLimiter, NewSession, NotOpened, browser_cookie_secure, canonical_browser_origin,
    extract_cookie, hash_to_hex, login_client_id, open_browser_session, require_fresh_admin,
    same_origin_request,
};

const FLOW_COOKIE_NAME: &str = "weaver_oidc";
const FLOW_PATH: &str = "/auth/oidc";
// Room for another app's whole authorization request, its addresses encoded.
const MAX_RETURN_PATH_BYTES: usize = 8 * 1024;
const LOGOUT_BODY_LIMIT_BYTES: usize = 16 * 1024;
// The page that links an account and shows how it went.
const SETTINGS_PATH: &str = "/settings/security";

pub(super) fn routes() -> Router {
    Router::new()
        .route("/auth/oidc/start", get(start_handler))
        .route("/auth/oidc/callback", get(callback_handler))
        .route(
            "/auth/oidc/backchannel-logout",
            post(backchannel_logout_handler).layer(DefaultBodyLimit::max(LOGOUT_BODY_LIMIT_BYTES)),
        )
}

type Service = Extension<Option<OidcSignIn>>;

pub(super) async fn start_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(limiter): Extension<LoginRateLimiter>,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    Extension(service): Service,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let query = query_pairs(query.as_deref());
    let link = query
        .iter()
        .any(|(name, value)| name == "link" && value == "1");
    let started = start(
        &request_auth,
        &limiter,
        &base_url,
        service.as_ref(),
        &query,
        link,
        peer,
        &headers,
    )
    .await;
    match started {
        Ok((started, secure)) => {
            let secure = if secure { "; Secure" } else { "" };
            let cookie = format!(
                "{FLOW_COOKIE_NAME}={}; Path={base_url}{FLOW_PATH}; HttpOnly; SameSite=Lax; \
                 Max-Age={FLOW_TTL_SECS}{secure}",
                started.cookie.expose()
            );
            redirect(&started.url, &[cookie])
        }
        Err(reason) => refused(&base_url, link, reason, &[]),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "independent request and application state"
)]
async fn start(
    request_auth: &RequestAuthContext,
    limiter: &LoginRateLimiter,
    base_url: &str,
    service: Option<&OidcSignIn>,
    query: &[(String, String)],
    link: bool,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> Result<(Started, bool), SignInReason> {
    let (service, _) = available(request_auth, service)?;
    let security = &request_auth.security;
    let (account, client) = limiter_keys(security, headers, peer);
    if limiter.too_many_failures(&account, &client) {
        return Err(SignInReason::RateLimited);
    }
    let origin = page_origin(security, peer, headers).ok_or(SignInReason::RequestRefused)?;
    let secure = browser_cookie_secure(security, peer, headers, &origin)
        .map_err(|_| SignInReason::RequestRefused)?;
    let (mode, return_to) = if link {
        if !same_origin_request(headers) {
            return Err(SignInReason::RequestRefused);
        }
        let caller = require_fresh_admin(request_auth, Some(peer), headers)
            .await
            .map_err(|_| SignInReason::ReauthRequired)?;
        let CallerIdentity::Jwt(session) = caller.identity else {
            return Err(SignInReason::ReauthRequired);
        };
        (
            FlowMode::Link {
                session: hash_to_hex(session),
            },
            SETTINGS_PATH.to_owned(),
        )
    } else {
        let asked = query
            .iter()
            .find(|(name, _)| name == "returnTo")
            .map(|(_, value)| value.as_str());
        (FlowMode::SignIn, safe_return_path(asked).to_owned())
    };
    let redirect_uri = format!("{origin}{base_url}{FLOW_PATH}/callback");
    let started = service
        .start(&request_auth.db, mode, origin, &redirect_uri, return_to)
        .await?;
    Ok((started, secure))
}

pub(super) async fn callback_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(limiter): Extension<LoginRateLimiter>,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    Extension(service): Service,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let query = query_pairs(query.as_deref());
    let (service, creds) = match available(&request_auth, service.as_ref()) {
        Ok(available) => available,
        Err(reason) => return refused(&base_url, false, reason, &[]),
    };
    let security = &request_auth.security;
    let (account, client) = limiter_keys(security, &headers, peer);
    if limiter.too_many_failures(&account, &client) {
        return refused(&base_url, false, SignInReason::RateLimited, &[]);
    }
    let cookie = extract_cookie(&headers, FLOW_COOKIE_NAME);
    let flow = match service.take(cookie.as_deref(), &query) {
        Ok(flow) => flow,
        Err(reason) => {
            limiter.record_failure(&account, &client);
            return refused(&base_url, false, reason, &[]);
        }
    };
    let link = match flow.mode {
        FlowMode::SignIn => false,
        FlowMode::Link { .. } => true,
    };
    let Ok(secure) = browser_cookie_secure(security, peer, &headers, &flow.origin) else {
        return refused(&base_url, link, SignInReason::RequestRefused, &[]);
    };
    let spent = format!(
        "{FLOW_COOKIE_NAME}=; Path={base_url}{FLOW_PATH}; HttpOnly; SameSite=Lax; Max-Age=0{}",
        if secure { "; Secure" } else { "" }
    );
    match service.complete(&request_auth.db, &flow, &query).await {
        Ok(Completed::SignedIn { proof }) => {
            limiter.record_success(&account, &client);
            let opened = open_browser_session(
                &request_auth.db,
                &creds.jwt_secret,
                &base_url,
                NewSession {
                    origin: flow.origin,
                    client_ip: security.resolve_client_ip(Some(peer), &headers),
                    secure,
                    remembered: false,
                    proof,
                },
            )
            .await;
            match opened {
                Ok(opened) => {
                    redirect(&in_app(&base_url, &flow.return_to), &[spent, opened.cookie])
                }
                Err(NotOpened::Changed) => {
                    refused(&base_url, false, SignInReason::ProviderChanged, &[spent])
                }
                Err(NotOpened::Failed) => refused(&base_url, false, SignInReason::Failed, &[spent]),
            }
        }
        Ok(Completed::Linked) => redirect(&in_app(&base_url, &flow.return_to), &[spent]),
        Err(reason) => {
            if counts_as_failure(reason) {
                limiter.record_failure(&account, &client);
            }
            refused(&base_url, link, reason, &[spent])
        }
    }
}

#[derive(Deserialize)]
pub(super) struct LogoutNotice {
    logout_token: String,
}

pub(super) async fn backchannel_logout_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(limiter): Extension<LoginRateLimiter>,
    Extension(service): Service,
    headers: HeaderMap,
    body: Result<Form<LogoutNotice>, FormRejection>,
) -> Response {
    let mut response = logout_answer(
        &request_auth,
        &limiter,
        service.as_ref(),
        peer,
        &headers,
        body,
    )
    .await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn logout_answer(
    request_auth: &RequestAuthContext,
    limiter: &LoginRateLimiter,
    service: Option<&OidcSignIn>,
    peer: SocketAddr,
    headers: &HeaderMap,
    body: Result<Form<LogoutNotice>, FormRejection>,
) -> Response {
    // Counted apart from sign-ins, so a notice that does not verify never
    // keeps the operator out.
    let client = format!(
        "oidc-logout:{}",
        login_client_id(&request_auth.security, headers, Some(peer))
    );
    if limiter.too_many_failures(&client, &client) {
        return super::status_error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "too many logout notices were refused",
        );
    }
    let notice = match body {
        Ok(Form(notice)) => notice,
        Err(rejection) => {
            let status = match rejection.status() {
                StatusCode::PAYLOAD_TOO_LARGE => StatusCode::PAYLOAD_TOO_LARGE,
                _ => StatusCode::BAD_REQUEST,
            };
            return super::status_error_response(status, "a logout token is required");
        }
    };
    let accepted = match available(request_auth, service) {
        Ok((service, _)) => {
            service
                .back_channel_logout(&request_auth.db, &notice.logout_token)
                .await
        }
        Err(_) => Err(LogoutRefusal::NotAvailable),
    };
    match accepted {
        Ok(()) => StatusCode::OK.into_response(),
        Err(LogoutRefusal::NotAvailable) => super::coded_error_response(
            StatusCode::NOT_FOUND,
            SignInReason::NotAvailable.into(),
            "no sign-in provider is in use",
        ),
        Err(LogoutRefusal::Invalid(reason)) => {
            limiter.record_failure(&client, &client);
            super::coded_error_response(
                StatusCode::BAD_REQUEST,
                SignInReason::Protocol(reason).into(),
                "the logout token was refused",
            )
        }
        Err(LogoutRefusal::Busy | LogoutRefusal::ProviderDown | LogoutRefusal::Failed) => {
            super::status_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "the logout notice could not be handled; send it again",
            )
        }
    }
}

// A provider sign-in stands in for a login, so it needs one to exist.
fn available<'a>(
    request_auth: &RequestAuthContext,
    service: Option<&'a OidcSignIn>,
) -> Result<(&'a OidcSignIn, CachedLoginAuth), SignInReason> {
    if !request_auth.security.authenticated_access_mode() {
        return Err(SignInReason::NotAvailable);
    }
    service
        .zip(request_auth.auth_cache.snapshot())
        .ok_or(SignInReason::NotAvailable)
}

fn limiter_keys(
    security: &RuntimeSecurityConfig,
    headers: &HeaderMap,
    peer: SocketAddr,
) -> (String, String) {
    let client = login_client_id(security, headers, Some(peer));
    (format!("oidc:{client}"), client)
}

// Whether a refused callback is a failed attempt. One the provider or this
// server is at fault for is not.
fn counts_as_failure(reason: SignInReason) -> bool {
    match reason {
        SignInReason::AccountNotAllowed
        | SignInReason::GroupRequired
        | SignInReason::GroupsMissing
        | SignInReason::GroupsMalformed
        | SignInReason::GroupsTooMany => true,
        SignInReason::NotAvailable
        | SignInReason::RequestRefused
        | SignInReason::Expired
        | SignInReason::ProviderChanged
        | SignInReason::ReauthRequired
        | SignInReason::SessionEnded
        | SignInReason::RateLimited
        | SignInReason::Failed
        | SignInReason::Protocol(_) => false,
    }
}

// The browser origin a navigation comes from, which its session is then bound
// to. The page that asked names it when it may; otherwise it is the address
// the request was sent to. `None` when another site's page asked.
pub(super) fn page_origin(
    security: &RuntimeSecurityConfig,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> Option<String> {
    let host = super::routes::host_header_authority(headers).ok()??;
    if headers.contains_key(header::ORIGIN) || headers.contains_key(header::REFERER) {
        let origin = named_origin(headers)?;
        return security
            .is_websocket_origin_allowed(&origin, Some(&host), Some(peer), headers)
            .then_some(origin);
    }
    requested_origin(security, peer, headers)
}

// The address the asking page is on, as the browser or the request names it,
// for an answer that depends on it but grants nothing.
pub(super) fn asking_origin(
    security: &RuntimeSecurityConfig,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> Option<String> {
    if headers.contains_key(header::ORIGIN) || headers.contains_key(header::REFERER) {
        return named_origin(headers);
    }
    requested_origin(security, peer, headers)
}

fn requested_origin(
    security: &RuntimeSecurityConfig,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> Option<String> {
    let secure = browser_cookie_secure(security, peer, headers, "").ok()?;
    let host = headers.get(header::HOST)?.to_str().ok()?;
    let scheme = if secure { "https" } else { "http" };
    canonical(&format!("{scheme}://{host}"))
}

fn named_origin(headers: &HeaderMap) -> Option<String> {
    if headers.contains_key(header::ORIGIN) {
        return canonical_browser_origin(headers).ok();
    }
    let mut values = headers.get_all(header::REFERER).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    canonical(value)
}

fn canonical(address: &str) -> Option<String> {
    let url = reqwest::Url::parse(address).ok()?;
    (weaver_server_core::UrlScheme::of(url.scheme()).is_http() && url.host_str().is_some())
        .then(|| url.origin().ascii_serialization())
}

// A path inside this app, or its front page.
fn safe_return_path(asked: Option<&str>) -> &str {
    asked
        .filter(|path| {
            path.len() <= MAX_RETURN_PATH_BYTES
                && path.starts_with('/')
                && !path.starts_with("//")
                && !path.starts_with("/auth/")
                && !path.starts_with("/api/")
                && path
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic() && byte != b'\\')
        })
        .unwrap_or("/")
}

// `path` as the browser sees it. The front page under a base URL is the base
// URL itself.
fn in_app(base_url: &str, path: &str) -> String {
    if base_url.is_empty() {
        return path.to_owned();
    }
    match path.strip_prefix('/') {
        Some(rest) if rest.is_empty() || rest.starts_with(['?', '#']) => {
            format!("{base_url}{rest}")
        }
        _ => format!("{base_url}{path}"),
    }
}

fn refused(base_url: &str, link: bool, reason: SignInReason, cookies: &[String]) -> Response {
    let page = in_app(base_url, if link { SETTINGS_PATH } else { "/" });
    redirect(&format!("{page}?oidc={}", reason.code()), cookies)
}

fn redirect(to: &str, cookies: &[String]) -> Response {
    let Ok(location) = HeaderValue::from_str(to) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut response = StatusCode::FOUND.into_response();
    let headers = response.headers_mut();
    headers.insert(header::LOCATION, location);
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    for cookie in cookies {
        // Cookie values are made here, of characters a header may hold.
        if let Ok(cookie) = HeaderValue::from_str(cookie) {
            headers.append(header::SET_COOKIE, cookie);
        }
    }
    response
}

fn query_pairs(query: Option<&str>) -> Vec<(String, String)> {
    let mut url = reqwest::Url::parse("http://localhost/").expect("a fixed address parses");
    url.set_query(query);
    url.query_pairs().into_owned().collect()
}
