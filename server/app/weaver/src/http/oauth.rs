// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Linking other apps with OAuth 2: what this server supports, registering an
// app, the operator's answer, and the token endpoints. The question to the
// operator, `/oauth/authorize`, is a page of the web app.
//
// Nothing here waits on the pipeline or opens a connection. No token, code,
// verifier or return address is logged.

use std::net::SocketAddr;

use axum::extract::rejection::{FormRejection, JsonRejection};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension, Form};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use weaver_server_core::auth::oauth_server::{
    ACCESS_TOKEN_TTL_SECS, AuthorizationRequest, CHALLENGE_METHOD, CLIENT_AUTH_METHOD,
    ClientMetadata, ClientRefusal, GrantType, OauthErrorCode, RESPONSE_TYPE, RegistrationRefusal,
    TokenRefusal, TokenRequest,
};
use weaver_server_core::auth::{OauthScope, RevocationOutcome};

use super::assets::BaseUrl;
use super::auth::{carries_machine_credential, require_fresh_admin, validate_browser_csrf};
use super::{Refused, RequestAuthContext};
use crate::http::json_response::JsonResponse;
use weaver_server_api::refusal_code::RefusalCode;

const REGISTRATION_BODY_LIMIT_BYTES: usize = 16 * 1024;
const DECISION_BODY_LIMIT_BYTES: usize = 16 * 1024;
const TOKEN_BODY_LIMIT_BYTES: usize = 8 * 1024;

// Where an app asks what this server supports.
pub(super) const METADATA_PATH: &str = "/.well-known/oauth-authorization-server";

// The metadata of a server under `base_url`. RFC 8414 puts the base URL after
// the well-known path, so this route belongs outside the base URL's own.
pub(super) fn metadata_routes(base_url: &BaseUrl, request_auth: RequestAuthContext) -> Router {
    Router::new()
        .route(
            &format!("{METADATA_PATH}{}", base_url.0),
            get(metadata_handler),
        )
        .layer(Extension(request_auth))
        .layer(Extension(base_url.clone()))
}

pub(super) fn routes() -> Router {
    Router::new()
        .route(
            "/oauth/register",
            post(register_handler).layer(DefaultBodyLimit::max(REGISTRATION_BODY_LIMIT_BYTES)),
        )
        .route(
            "/oauth/authorize/decision",
            post(decision_handler).layer(DefaultBodyLimit::max(DECISION_BODY_LIMIT_BYTES)),
        )
        .route(
            "/oauth/token",
            post(token_handler).layer(DefaultBodyLimit::max(TOKEN_BODY_LIMIT_BYTES)),
        )
        .route(
            "/oauth/revoke",
            post(revoke_handler).layer(DefaultBodyLimit::max(TOKEN_BODY_LIMIT_BYTES)),
        )
}

#[derive(Serialize)]
struct ServerMetadata {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    revocation_endpoint: String,
    registration_endpoint: String,
    response_types_supported: [&'static str; 1],
    grant_types_supported: [&'static str; 2],
    scopes_supported: [&'static str; 3],
    token_endpoint_auth_methods_supported: [&'static str; 1],
    revocation_endpoint_auth_methods_supported: [&'static str; 1],
    code_challenge_methods_supported: [&'static str; 1],
}

async fn metadata_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    headers: HeaderMap,
) -> Response {
    let Some(origin) = super::oidc::page_origin(&request_auth.security, peer, &headers) else {
        return super::status_error_response(
            StatusCode::BAD_REQUEST,
            "this server's address could not be told from the request",
        );
    };
    let issuer = format!("{origin}{base_url}");
    unstored(JsonResponse(ServerMetadata {
        authorization_endpoint: format!("{issuer}/oauth/authorize"),
        token_endpoint: format!("{issuer}/oauth/token"),
        revocation_endpoint: format!("{issuer}/oauth/revoke"),
        registration_endpoint: format!("{issuer}/oauth/register"),
        issuer,
        response_types_supported: [RESPONSE_TYPE],
        grant_types_supported: GrantType::ALL.map(GrantType::code),
        scopes_supported: OauthScope::ALL.map(OauthScope::code),
        token_endpoint_auth_methods_supported: [CLIENT_AUTH_METHOD],
        revocation_endpoint_auth_methods_supported: [CLIENT_AUTH_METHOD],
        code_challenge_methods_supported: [CHALLENGE_METHOD],
    }))
}

#[derive(Deserialize)]
struct RegistrationBody {
    client_name: Option<String>,
    redirect_uris: Option<Vec<String>>,
    client_uri: Option<String>,
    software_id: Option<String>,
    token_endpoint_auth_method: Option<String>,
    grant_types: Option<Vec<String>>,
    response_types: Option<Vec<String>>,
}

#[derive(Serialize)]
struct Registration {
    client_id: String,
    client_id_issued_at: i64,
    client_name: String,
    redirect_uris: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    software_id: Option<String>,
    token_endpoint_auth_method: &'static str,
    grant_types: [&'static str; 2],
    response_types: [&'static str; 1],
}

async fn register_handler(
    Extension(request_auth): Extension<RequestAuthContext>,
    body: Result<Json<RegistrationBody>, JsonRejection>,
) -> Response {
    let asked = match body {
        Ok(Json(asked)) => asked,
        Err(rejection) => {
            return registration_refused(&if too_large(rejection.status()) {
                RegistrationRefusal::TooLarge
            } else {
                RegistrationRefusal::Unreadable
            });
        }
    };
    let metadata = ClientMetadata {
        client_name: asked.client_name,
        redirect_uris: asked.redirect_uris,
        client_uri: asked.client_uri,
        software_id: asked.software_id,
        token_endpoint_auth_method: asked.token_endpoint_auth_method,
        grant_types: asked.grant_types,
        response_types: asked.response_types,
    };
    match request_auth
        .oauth
        .register(&request_auth.db, metadata)
        .await
    {
        Ok(client) => unstored((
            StatusCode::CREATED,
            JsonResponse(Registration {
                client_id: client.client_id,
                client_id_issued_at: client.issued_at,
                client_name: client.name,
                redirect_uris: client.redirect_uris,
                client_uri: client.client_uri,
                software_id: client.software_id,
                token_endpoint_auth_method: CLIENT_AUTH_METHOD,
                grant_types: GrantType::ALL.map(GrantType::code),
                response_types: [RESPONSE_TYPE],
            }),
        )),
        Err(refusal) => registration_refused(&refusal),
    }
}

fn registration_refused(refusal: &RegistrationRefusal) -> Response {
    let status = match refusal {
        RegistrationRefusal::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        RegistrationRefusal::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
        RegistrationRefusal::Unreadable
        | RegistrationRefusal::NameInvalid
        | RegistrationRefusal::RedirectUriCount
        | RegistrationRefusal::RedirectUriInvalid
        | RegistrationRefusal::ClientUriInvalid
        | RegistrationRefusal::SoftwareIdInvalid
        | RegistrationRefusal::AuthMethodUnsupported
        | RegistrationRefusal::GrantTypesUnsupported
        | RegistrationRefusal::ResponseTypesUnsupported => StatusCode::BAD_REQUEST,
    };
    oauth_refused(status, refusal.code(), &refusal.to_string())
}

// The authorization request as the consent page read it, and the answer.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Decision {
    approved: bool,
    response_type: Option<String>,
    client_id: Option<String>,
    redirect_uri: Option<String>,
    scope: Option<String>,
    state: Option<String>,
    code_challenge: Option<String>,
    code_challenge_method: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Decided {
    redirect_uri: String,
}

async fn decision_handler(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(request_auth): Extension<RequestAuthContext>,
    headers: HeaderMap,
    body: Result<Json<Decision>, JsonRejection>,
) -> Response {
    // Only the operator's own browser answers: an API key or an access token
    // must not hand out further access.
    if carries_machine_credential(&headers) {
        return super::coded_error_response(
            StatusCode::UNAUTHORIZED,
            RefusalCode::AuthenticationRequired,
            "a signed-in browser is required",
        );
    }
    if let Err(status) =
        validate_browser_csrf(&request_auth.db, &request_auth.security, &headers).await
    {
        return super::refusal_response(Refused::Caller(status), &headers);
    }
    // Allowing an app creates a credential, so it asks what creating an API
    // key asks: an administrator, and a recent password check. Refusing one
    // gives nothing away and needs no password.
    let password_due = match require_fresh_admin(&request_auth, Some(peer), &headers).await {
        Ok(_) => false,
        Err(Refused::Caller(StatusCode::PRECONDITION_REQUIRED)) => true,
        Err(refused) => return super::refusal_response(refused, &headers),
    };
    let decision = match body {
        Ok(Json(decision)) => decision,
        Err(rejection) => {
            let status = if too_large(rejection.status()) {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return oauth_refused(
                status,
                OauthErrorCode::InvalidRequest,
                "the request could not be read",
            );
        }
    };
    if decision.approved && password_due {
        return super::status_error_response(
            StatusCode::PRECONDITION_REQUIRED,
            "recent password verification required",
        );
    }
    let request = AuthorizationRequest {
        response_type: decision.response_type,
        client_id: decision.client_id,
        redirect_uri: decision.redirect_uri,
        scope: decision.scope,
        state: decision.state,
        code_challenge: decision.code_challenge,
        code_challenge_method: decision.code_challenge_method,
    };
    match request_auth
        .oauth
        .decide(&request_auth.db, request, decision.approved)
        .await
    {
        Ok(redirect_uri) => unstored(JsonResponse(Decided { redirect_uri })),
        Err(refusal) => {
            let status = match refusal {
                ClientRefusal::UnknownClient | ClientRefusal::RedirectMismatch => {
                    StatusCode::BAD_REQUEST
                }
                ClientRefusal::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
            };
            oauth_refused(status, refusal.code(), &refusal.to_string())
        }
    }
}

#[derive(Deserialize)]
struct TokenForm {
    grant_type: Option<String>,
    client_id: Option<String>,
    code: Option<String>,
    redirect_uri: Option<String>,
    code_verifier: Option<String>,
    refresh_token: Option<String>,
}

#[derive(Serialize)]
struct TokenAnswer<'a> {
    access_token: &'a str,
    token_type: &'static str,
    expires_in: i64,
    refresh_token: &'a str,
    scope: &'static str,
}

async fn token_handler(
    Extension(request_auth): Extension<RequestAuthContext>,
    body: Result<Form<TokenForm>, FormRejection>,
) -> Response {
    let form = match body {
        Ok(Form(form)) => form,
        Err(rejection) => {
            return token_refused(&if too_large(rejection.status()) {
                TokenRefusal::TooLarge
            } else {
                TokenRefusal::Unreadable
            });
        }
    };
    let request = TokenRequest {
        grant_type: form.grant_type,
        client_id: form.client_id,
        code: form.code,
        redirect_uri: form.redirect_uri,
        code_verifier: form.code_verifier,
        refresh_token: form.refresh_token,
    };
    match request_auth.oauth.token(&request_auth.db, request).await {
        Ok(issued) => unstored(JsonResponse(TokenAnswer {
            access_token: issued.access_token.expose(),
            token_type: "Bearer",
            expires_in: ACCESS_TOKEN_TTL_SECS,
            refresh_token: issued.refresh_token.expose(),
            scope: issued.scope.code(),
        })),
        Err(refusal) => token_refused(&refusal),
    }
}

fn token_refused(refusal: &TokenRefusal) -> Response {
    let status = match refusal {
        TokenRefusal::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        TokenRefusal::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
        TokenRefusal::Unreadable
        | TokenRefusal::ClientMissing
        | TokenRefusal::GrantType
        | TokenRefusal::Missing(_)
        | TokenRefusal::VerifierInvalid
        | TokenRefusal::Code(_)
        | TokenRefusal::Refresh(_) => StatusCode::BAD_REQUEST,
    };
    oauth_refused(status, refusal.code(), &refusal.to_string())
}

#[derive(Deserialize)]
struct RevocationForm {
    client_id: Option<String>,
    token: String,
}

async fn revoke_handler(
    Extension(request_auth): Extension<RequestAuthContext>,
    body: Result<Form<RevocationForm>, FormRejection>,
) -> Response {
    let form = match body {
        Ok(Form(form)) => form,
        Err(rejection) => {
            return token_refused(&if too_large(rejection.status()) {
                TokenRefusal::TooLarge
            } else {
                TokenRefusal::Unreadable
            });
        }
    };
    let Some(client_id) = form.client_id else {
        return token_refused(&TokenRefusal::ClientMissing);
    };
    match request_auth
        .oauth
        .revoke(&request_auth.db, client_id, &form.token)
        .await
    {
        // One answer for all three: an app learns nothing of another's token.
        Ok(
            RevocationOutcome::Revoked
            | RevocationOutcome::UnknownToken
            | RevocationOutcome::OtherClient,
        ) => unstored(StatusCode::OK),
        // The token still works, so the app is not told otherwise.
        Err(failure) => token_refused(&TokenRefusal::Failed(failure)),
    }
}

fn too_large(status: StatusCode) -> bool {
    status == StatusCode::PAYLOAD_TOO_LARGE
}

#[derive(Serialize)]
struct OauthRefusal<'a> {
    error: &'static str,
    error_description: &'a str,
}

fn oauth_refused(status: StatusCode, code: OauthErrorCode, description: &str) -> Response {
    unstored((
        status,
        JsonResponse(OauthRefusal {
            error: code.as_str(),
            error_description: description,
        }),
    ))
}

// An answer no cache keeps.
fn unstored(answer: impl IntoResponse) -> Response {
    let mut response = answer.into_response();
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    response
}
