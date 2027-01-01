// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Signing in with a passkey, beside `/api/login`. No answer names a login or
// a passkey, and no log line carries a challenge or a ceremony id.

use std::net::SocketAddr;

use axum::extract::rejection::JsonRejection;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use weaver_server_core::auth::passkeys::PublicKeyCredential;
use weaver_server_core::auth::{
    CachedLoginAuth, PasskeyError, PasskeyRefusal, Passkeys, SignInProof,
};
use weaver_server_core::security::RuntimeSecurityConfig;

use super::RequestAuthContext;
use super::assets::BaseUrl;
use super::auth::{
    LoginRateLimiter, NewSession, NotOpened, browser_cookie_secure, canonical_browser_origin,
    login_client_id, open_browser_session, signed_in_answer,
};
use crate::http::json_response::JsonResponse;
use weaver_server_api::refusal_code::RefusalCode;

// An assertion is a few kilobytes at most.
const BODY_LIMIT_BYTES: usize = 64 * 1024;

pub(super) fn routes() -> Router {
    Router::new()
        .route("/api/auth/passkey/start", post(start_handler))
        .route(
            "/api/auth/passkey/finish",
            post(finish_handler).layer(DefaultBodyLimit::max(BODY_LIMIT_BYTES)),
        )
}

// Why a passkey sign-in was turned away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    BrowserRequest,
    ProxyProtocol,
    RateLimited,
    // The body is no authenticator's answer.
    Unreadable,
    Passkey(PasskeyRefusal),
    Failed,
}

impl Refusal {
    // Whether it is a failed attempt. One this server is at fault for, or that
    // tried nothing, is not.
    const fn counts(self) -> bool {
        match self {
            Self::Unreadable => true,
            Self::Passkey(refusal) => match refusal {
                PasskeyRefusal::Rejected(_) | PasskeyRefusal::CeremonyExpired => true,
                PasskeyRefusal::OriginUnsupported
                | PasskeyRefusal::NotAvailable
                | PasskeyRefusal::NameInvalid
                | PasskeyRefusal::AlreadyAdded
                | PasskeyRefusal::TooMany
                | PasskeyRefusal::NotFound => false,
            },
            Self::BrowserRequest | Self::ProxyProtocol | Self::RateLimited | Self::Failed => false,
        }
    }

    fn answer(self) -> Response {
        let (status, code, message) = match self {
            Self::BrowserRequest => (
                StatusCode::FORBIDDEN,
                RefusalCode::InvalidBrowserRequest,
                "a single valid Origin is required",
            ),
            Self::ProxyProtocol => (
                StatusCode::BAD_REQUEST,
                RefusalCode::InvalidProxyProtocol,
                "invalid proxy protocol header",
            ),
            Self::RateLimited => {
                return super::status_error_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many login attempts",
                );
            }
            Self::Unreadable => (
                StatusCode::BAD_REQUEST,
                RefusalCode::PasskeyRequestInvalid,
                "the passkey answer cannot be read",
            ),
            Self::Passkey(refusal) => {
                let status = match refusal {
                    PasskeyRefusal::Rejected(_) => StatusCode::UNAUTHORIZED,
                    PasskeyRefusal::NotAvailable => StatusCode::NOT_FOUND,
                    PasskeyRefusal::OriginUnsupported
                    | PasskeyRefusal::CeremonyExpired
                    | PasskeyRefusal::NameInvalid
                    | PasskeyRefusal::AlreadyAdded
                    | PasskeyRefusal::TooMany
                    | PasskeyRefusal::NotFound => StatusCode::BAD_REQUEST,
                };
                (
                    status,
                    RefusalCode::Passkey(refusal.code()),
                    refusal.message(),
                )
            }
            Self::Failed => {
                return super::status_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "passkey sign-in failed",
                );
            }
        };
        super::coded_error_response(status, code, message)
    }
}

impl From<PasskeyError> for Refusal {
    fn from(error: PasskeyError) -> Self {
        match error {
            PasskeyError::Refused(refusal) => {
                if let PasskeyRefusal::Rejected(reason) = refusal {
                    tracing::info!(%reason, "passkey sign-in refused");
                }
                Self::Passkey(refusal)
            }
            PasskeyError::Random | PasskeyError::Storage(_) => {
                tracing::error!(%error, "passkey sign-in failed");
                Self::Failed
            }
        }
    }
}

// The browser and the login behind one request.
struct Admitted {
    creds: CachedLoginAuth,
    origin: String,
    // The limiter keys. Passkey attempts have an account key of their own, so
    // they never lock the password out for other browsers.
    account: String,
    client: String,
}

fn admit(
    request_auth: &RequestAuthContext,
    limiter: &LoginRateLimiter,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> Result<Admitted, Refusal> {
    let security: &RuntimeSecurityConfig = &request_auth.security;
    if !security.authenticated_access_mode() {
        return Err(Refusal::Passkey(PasskeyRefusal::NotAvailable));
    }
    let origin = canonical_browser_origin(headers).map_err(|_| Refusal::BrowserRequest)?;
    let creds = request_auth
        .auth_cache
        .snapshot()
        .ok_or(Refusal::Passkey(PasskeyRefusal::NotAvailable))?;
    let client = login_client_id(security, headers, Some(peer));
    let account = format!("passkey:{client}");
    if limiter.too_many_failures(&account, &client) {
        return Err(Refusal::RateLimited);
    }
    Ok(Admitted {
        creds,
        origin,
        account,
        client,
    })
}

// What the page needs to ask the browser for a passkey.
#[derive(Serialize)]
struct StartAnswer<'a, Options> {
    ceremony: &'a str,
    options: &'a Options,
}

pub(super) async fn start_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(limiter): Extension<LoginRateLimiter>,
    Extension(passkeys): Extension<Passkeys>,
    headers: HeaderMap,
) -> Response {
    let started = admit(&request_auth, &limiter, peer, &headers)
        .and_then(|admitted| Ok(passkeys.start_sign_in(&admitted.origin)?));
    no_store(match started {
        Ok(started) => JsonResponse(StartAnswer {
            ceremony: started.ceremony.expose(),
            options: &started.options,
        })
        .into_response(),
        Err(refusal) => refusal.answer(),
    })
}

#[derive(Deserialize)]
pub(super) struct FinishRequest {
    ceremony: String,
    credential: PublicKeyCredential,
    #[serde(default)]
    remember: bool,
}

pub(super) async fn finish_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(limiter): Extension<LoginRateLimiter>,
    Extension(passkeys): Extension<Passkeys>,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    headers: HeaderMap,
    body: Result<Json<FinishRequest>, JsonRejection>,
) -> Response {
    let admitted = match admit(&request_auth, &limiter, peer, &headers) {
        Ok(admitted) => admitted,
        Err(refusal) => return no_store(refusal.answer()),
    };
    let answer = match finish(&request_auth, passkeys, &admitted, peer, &headers, body).await {
        Ok((secure, remember)) => {
            limiter.record_success(&admitted.account, &admitted.client);
            let security = &request_auth.security;
            let remembered = remember && security.remembered_client_allowed(Some(peer), &headers);
            open_browser_session(
                &request_auth.db,
                &admitted.creds.jwt_secret,
                &base_url,
                NewSession {
                    origin: admitted.origin,
                    client_ip: security.resolve_client_ip(Some(peer), &headers),
                    secure,
                    remembered,
                    proof: SignInProof::Passkey,
                },
            )
            .await
            .map_or_else(
                |(NotOpened::Changed | NotOpened::Failed)| Refusal::Failed.answer(),
                |opened| signed_in_answer(opened, remembered),
            )
        }
        Err(refusal) => {
            if refusal.counts() {
                limiter.record_failure(&admitted.account, &admitted.client);
            }
            refusal.answer()
        }
    };
    no_store(answer)
}

// Whether the session's cookie is for https only, and whether it was asked to
// be remembered.
async fn finish(
    request_auth: &RequestAuthContext,
    passkeys: Passkeys,
    admitted: &Admitted,
    peer: SocketAddr,
    headers: &HeaderMap,
    body: Result<Json<FinishRequest>, JsonRejection>,
) -> Result<(bool, bool), Refusal> {
    let secure = browser_cookie_secure(&request_auth.security, peer, headers, &admitted.origin)
        .map_err(|_| Refusal::ProxyProtocol)?;
    let Json(request) = body.map_err(|_| Refusal::Unreadable)?;
    let db = request_auth.db.clone();
    let origin = admitted.origin.clone();
    let remember = request.remember;
    let signed_in = tokio::task::spawn_blocking(move || {
        passkeys.finish_sign_in(&db, &origin, &request.ceremony, &request.credential)
    })
    .await
    .map_err(|error| {
        tracing::error!(%error, "passkey sign-in task failed");
        Refusal::Failed
    })??;
    tracing::info!(
        passkey_id = signed_in.passkey_id,
        "signed in with a passkey"
    );
    Ok((secure, remember))
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}
