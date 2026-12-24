// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Linking other apps to this server with OAuth 2: registering an app, asking
// the operator, and the codes and tokens a link lives by. Authorization code
// grant with S256 PKCE, public clients, rotating refresh tokens.
//
// Nothing here opens a connection: an app's addresses are compared and handed
// back to the browser, never fetched. A refusal is a type; its wire code and
// fixed text are derived from it.

use std::sync::Arc;

use reqwest::Url;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_oidc::pkce::{S256, random_urlsafe, s256_challenge};
use weaver_server_oidc::{OidcError, OsRandom, RandomSource, Secret};

use super::oidc_sign_in::{Clock, SystemClock, unix};
use super::{
    AccessGrant, CodeRefusal, ConnectedApp, NewClient, NewCode, NewTokenPair, OauthQueries,
    OauthScope, PresentedCode, PresentedToken, RefreshRefusal, RevocationOutcome, StoredClient,
    hash_api_key,
};

pub const CODE_TTL_SECS: i64 = 60;
pub const ACCESS_TOKEN_TTL_SECS: i64 = 15 * 60;
// How long a link lasts without being used.
pub const REFRESH_TOKEN_TTL_SECS: i64 = 90 * 24 * 60 * 60;

pub const RESPONSE_TYPE: &str = "code";
// Apps hold no secret, so none authenticates itself.
pub const CLIENT_AUTH_METHOD: &str = "none";
pub const CHALLENGE_METHOD: &str = S256;

const ACCESS_PREFIX: &str = "wvat_";
const REFRESH_PREFIX: &str = "wvrt_";
const SECRET_BYTES: usize = 32;
const CLIENT_ID_BYTES: usize = 16;
// 32 bytes in base64url without padding.
const ENCODED_SECRET_LEN: usize = 43;

const MAX_NAME_CHARS: usize = 100;
const MAX_SOFTWARE_ID_CHARS: usize = 100;
const MAX_REDIRECT_URIS: usize = 5;
const MAX_URI_BYTES: usize = 2048;
const MAX_STATE_BYTES: usize = 512;

// The error codes an app is answered with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OauthErrorCode {
    InvalidRequest,
    InvalidClient,
    InvalidGrant,
    InvalidScope,
    UnsupportedGrantType,
    UnsupportedResponseType,
    AccessDenied,
    InvalidRedirectUri,
    InvalidClientMetadata,
    ServerError,
}

impl OauthErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::InvalidClient => "invalid_client",
            Self::InvalidGrant => "invalid_grant",
            Self::InvalidScope => "invalid_scope",
            Self::UnsupportedGrantType => "unsupported_grant_type",
            Self::UnsupportedResponseType => "unsupported_response_type",
            Self::AccessDenied => "access_denied",
            Self::InvalidRedirectUri => "invalid_redirect_uri",
            Self::InvalidClientMetadata => "invalid_client_metadata",
            Self::ServerError => "server_error",
        }
    }
}

// The ways to ask for tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantType {
    AuthorizationCode,
    RefreshToken,
}

impl GrantType {
    pub const ALL: [Self; 2] = [Self::AuthorizationCode, Self::RefreshToken];

    pub fn code(self) -> &'static str {
        match self {
            Self::AuthorizationCode => "authorization_code",
            Self::RefreshToken => "refresh_token",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|grant| grant.code() == code)
    }
}

// This server's own fault, never the app's.
#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error("no random bytes are available")]
    Random,
    #[error("the storage failed")]
    Storage(#[from] StateError),
    #[error("the storage task stopped")]
    Stopped,
}

impl Failure {
    // The cause stays in this server's log. It names no token or address.
    fn log(&self) {
        match self {
            Self::Random | Self::Stopped => tracing::error!("OAuth request failed: {self}"),
            Self::Storage(error) => tracing::error!(%error, "OAuth storage failed"),
        }
    }
}

// What an app says about itself, as sent.
#[derive(Debug, Clone, Default)]
pub struct ClientMetadata {
    pub client_name: Option<String>,
    pub redirect_uris: Option<Vec<String>>,
    pub client_uri: Option<String>,
    pub software_id: Option<String>,
    pub token_endpoint_auth_method: Option<String>,
    pub grant_types: Option<Vec<String>>,
    pub response_types: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct RegisteredClient {
    pub client_id: String,
    pub issued_at: i64,
    pub name: String,
    pub redirect_uris: Vec<String>,
    pub client_uri: Option<String>,
    pub software_id: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum RegistrationRefusal {
    #[error("the request is not readable client metadata")]
    Unreadable,
    #[error("the request is too large")]
    TooLarge,
    #[error("client_name must have 1 to {MAX_NAME_CHARS} characters and no control characters")]
    NameInvalid,
    #[error("redirect_uris must name 1 to {MAX_REDIRECT_URIS} addresses")]
    RedirectUriCount,
    #[error(
        "a redirect URI must be an http or https address with a host, without a fragment or a user name"
    )]
    RedirectUriInvalid,
    #[error(
        "client_uri must be an http or https address with a host, without a fragment or a user name"
    )]
    ClientUriInvalid,
    #[error("software_id may have {MAX_SOFTWARE_ID_CHARS} characters and no control characters")]
    SoftwareIdInvalid,
    #[error("token_endpoint_auth_method must be none")]
    AuthMethodUnsupported,
    #[error("grant_types may name authorization_code and refresh_token")]
    GrantTypesUnsupported,
    #[error("response_types must be code")]
    ResponseTypesUnsupported,
    #[error("the server could not register the app")]
    Failed(#[from] Failure),
}

impl RegistrationRefusal {
    pub fn code(&self) -> OauthErrorCode {
        match self {
            Self::RedirectUriCount | Self::RedirectUriInvalid => OauthErrorCode::InvalidRedirectUri,
            Self::Unreadable
            | Self::TooLarge
            | Self::NameInvalid
            | Self::ClientUriInvalid
            | Self::SoftwareIdInvalid
            | Self::AuthMethodUnsupported
            | Self::GrantTypesUnsupported
            | Self::ResponseTypesUnsupported => OauthErrorCode::InvalidClientMetadata,
            Self::Failed(_) => OauthErrorCode::ServerError,
        }
    }
}

// The query an app sends the operator's browser with, as it came.
#[derive(Clone, Default)]
pub struct AuthorizationRequest {
    pub response_type: Option<String>,
    pub client_id: Option<String>,
    pub redirect_uri: Option<String>,
    pub scope: Option<String>,
    pub state: Option<String>,
    pub code_challenge: Option<String>,
    pub code_challenge_method: Option<String>,
}

// Why the browser is not sent back to the app: there is no address it can
// safely be sent to.
#[derive(Debug, thiserror::Error)]
pub enum ClientRefusal {
    #[error("the app is not registered")]
    UnknownClient,
    #[error("the address to return to is not one the app registered")]
    RedirectMismatch,
    #[error("the server could not answer")]
    Failed(#[from] Failure),
}

impl ClientRefusal {
    pub fn code(&self) -> OauthErrorCode {
        match self {
            Self::UnknownClient => OauthErrorCode::InvalidClient,
            Self::RedirectMismatch => OauthErrorCode::InvalidRedirectUri,
            Self::Failed(_) => OauthErrorCode::ServerError,
        }
    }
}

// Why the browser goes back to the app without a code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum AuthorizationRefusal {
    #[error("response_type must be code")]
    ResponseType,
    #[error("scope must be one of read, control and admin")]
    Scope,
    #[error("code_challenge_method must be S256")]
    ChallengeMethod,
    #[error("code_challenge must be 43 base64url characters")]
    Challenge,
    #[error("state is too long")]
    StateTooLong,
    #[error("the request was denied")]
    Denied,
}

impl AuthorizationRefusal {
    fn code(self) -> OauthErrorCode {
        match self {
            Self::ResponseType => OauthErrorCode::UnsupportedResponseType,
            Self::Scope => OauthErrorCode::InvalidScope,
            Self::ChallengeMethod | Self::Challenge | Self::StateTooLong => {
                OauthErrorCode::InvalidRequest
            }
            Self::Denied => OauthErrorCode::AccessDenied,
        }
    }
}

// A token request, as sent.
#[derive(Clone, Default)]
pub struct TokenRequest {
    pub grant_type: Option<String>,
    pub client_id: Option<String>,
    pub code: Option<String>,
    pub redirect_uri: Option<String>,
    pub code_verifier: Option<String>,
    pub refresh_token: Option<String>,
}

pub struct IssuedTokens {
    pub access_token: Secret,
    pub refresh_token: Secret,
    pub scope: OauthScope,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenParameter {
    Code,
    RedirectUri,
    CodeVerifier,
    RefreshToken,
}

impl TokenParameter {
    fn name(self) -> &'static str {
        match self {
            Self::Code => "code",
            Self::RedirectUri => "redirect_uri",
            Self::CodeVerifier => "code_verifier",
            Self::RefreshToken => "refresh_token",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TokenRefusal {
    #[error("the request is not a readable form")]
    Unreadable,
    #[error("the request is too large")]
    TooLarge,
    #[error("client_id is required")]
    ClientMissing,
    #[error("grant_type must be authorization_code or refresh_token")]
    GrantType,
    #[error("{} is required", .0.name())]
    Missing(TokenParameter),
    #[error("code_verifier must be 43 to 128 unreserved characters")]
    VerifierInvalid,
    #[error("{}", code_refusal_text(*.0))]
    Code(CodeRefusal),
    #[error("{}", refresh_refusal_text(*.0))]
    Refresh(RefreshRefusal),
    #[error("the server could not answer")]
    Failed(#[from] Failure),
}

const UNKNOWN_CLIENT: &str = "the app is not registered";

fn code_refusal_text(refusal: CodeRefusal) -> &'static str {
    match refusal {
        CodeRefusal::UnknownClient => UNKNOWN_CLIENT,
        CodeRefusal::UnknownCode
        | CodeRefusal::OtherClient
        | CodeRefusal::Reused
        | CodeRefusal::Expired => "the code is not valid",
        CodeRefusal::RedirectMismatch => "redirect_uri is not the one the code was issued for",
        CodeRefusal::ChallengeMismatch => "code_verifier does not match the code",
    }
}

fn refresh_refusal_text(refusal: RefreshRefusal) -> &'static str {
    match refusal {
        RefreshRefusal::UnknownClient => UNKNOWN_CLIENT,
        RefreshRefusal::UnknownToken
        | RefreshRefusal::OtherClient
        | RefreshRefusal::Reused
        | RefreshRefusal::Expired => "the refresh token is not valid",
    }
}

impl TokenRefusal {
    pub fn code(&self) -> OauthErrorCode {
        match self {
            Self::Unreadable | Self::TooLarge | Self::Missing(_) | Self::VerifierInvalid => {
                OauthErrorCode::InvalidRequest
            }
            Self::ClientMissing => OauthErrorCode::InvalidClient,
            Self::GrantType => OauthErrorCode::UnsupportedGrantType,
            Self::Code(refusal) => match refusal {
                CodeRefusal::UnknownClient => OauthErrorCode::InvalidClient,
                CodeRefusal::UnknownCode
                | CodeRefusal::OtherClient
                | CodeRefusal::Reused
                | CodeRefusal::Expired
                | CodeRefusal::RedirectMismatch
                | CodeRefusal::ChallengeMismatch => OauthErrorCode::InvalidGrant,
            },
            Self::Refresh(refusal) => match refusal {
                RefreshRefusal::UnknownClient => OauthErrorCode::InvalidClient,
                RefreshRefusal::UnknownToken
                | RefreshRefusal::OtherClient
                | RefreshRefusal::Reused
                | RefreshRefusal::Expired => OauthErrorCode::InvalidGrant,
            },
            Self::Failed(_) => OauthErrorCode::ServerError,
        }
    }
}

struct Inner {
    clock: Box<dyn Clock>,
    random: Box<dyn RandomSource>,
}

#[derive(Clone)]
pub struct OauthServer(Arc<Inner>);

impl std::fmt::Debug for OauthServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OauthServer").finish_non_exhaustive()
    }
}

impl Default for OauthServer {
    fn default() -> Self {
        Self::with_parts(Box::new(SystemClock), Box::new(OsRandom))
    }
}

impl OauthServer {
    pub fn with_parts(clock: Box<dyn Clock>, random: Box<dyn RandomSource>) -> Self {
        Self(Arc::new(Inner { clock, random }))
    }

    fn now(&self) -> i64 {
        unix(self.0.clock.now())
    }

    pub async fn register(
        &self,
        db: &Database,
        metadata: ClientMetadata,
    ) -> Result<RegisteredClient, RegistrationRefusal> {
        let name = metadata
            .client_name
            .filter(|name| readable_text(name, MAX_NAME_CHARS))
            .ok_or(RegistrationRefusal::NameInvalid)?;
        let redirect_uris = metadata
            .redirect_uris
            .filter(|uris| (1..=MAX_REDIRECT_URIS).contains(&uris.len()))
            .ok_or(RegistrationRefusal::RedirectUriCount)?;
        if !redirect_uris.iter().all(|uri| usable_uri(uri)) {
            return Err(RegistrationRefusal::RedirectUriInvalid);
        }
        if metadata
            .client_uri
            .as_deref()
            .is_some_and(|uri| !usable_uri(uri))
        {
            return Err(RegistrationRefusal::ClientUriInvalid);
        }
        if metadata
            .software_id
            .as_deref()
            .is_some_and(|id| !readable_text(id, MAX_SOFTWARE_ID_CHARS))
        {
            return Err(RegistrationRefusal::SoftwareIdInvalid);
        }
        if metadata
            .token_endpoint_auth_method
            .is_some_and(|method| method != CLIENT_AUTH_METHOD)
        {
            return Err(RegistrationRefusal::AuthMethodUnsupported);
        }
        if metadata.grant_types.is_some_and(|types| {
            types
                .iter()
                .any(|code| GrantType::from_code(code).is_none())
        }) {
            return Err(RegistrationRefusal::GrantTypesUnsupported);
        }
        if metadata
            .response_types
            .is_some_and(|types| types != [RESPONSE_TYPE])
        {
            return Err(RegistrationRefusal::ResponseTypesUnsupported);
        }
        let client = NewClient {
            client_id: self.random(CLIENT_ID_BYTES)?,
            name,
            client_uri: metadata.client_uri,
            software_id: metadata.software_id,
            redirect_uris,
            created_at: self.now(),
        };
        let stored = client.clone();
        blocking(db, move |db| db.register_oauth_client(&stored)).await?;
        Ok(RegisteredClient {
            client_id: client.client_id,
            issued_at: client.created_at,
            name: client.name,
            redirect_uris: client.redirect_uris,
            client_uri: client.client_uri,
            software_id: client.software_id,
        })
    }

    // The operator's answer. The address the browser goes back to the app
    // with carries a code, or why there is none.
    pub async fn decide(
        &self,
        db: &Database,
        request: AuthorizationRequest,
        approved: bool,
    ) -> Result<String, ClientRefusal> {
        registered_client(
            db,
            request.client_id.as_deref(),
            request.redirect_uri.as_deref(),
        )
        .await?;
        let client_id = request.client_id.clone().unwrap_or_default();
        let redirect_uri = request.redirect_uri.clone().unwrap_or_default();
        // A state past its bound is not repeated.
        let state = request
            .state
            .clone()
            .filter(|state| state.len() <= MAX_STATE_BYTES);
        let (scope, code_challenge) = match authorizable(request, approved) {
            Ok(asked) => asked,
            Err(refusal) => {
                return Ok(answer(
                    &redirect_uri,
                    &[
                        ("error", refusal.code().as_str()),
                        ("error_description", &refusal.to_string()),
                    ],
                    state.as_deref(),
                ));
            }
        };
        let code = Secret::new(self.random(SECRET_BYTES)?);
        let now = self.now();
        let stored = NewCode {
            code_hash: hash_api_key(code.expose()),
            client_id,
            redirect_uri: redirect_uri.clone(),
            scope,
            code_challenge,
            expires_at: now + CODE_TTL_SECS,
        };
        blocking(db, move |db| db.insert_oauth_code(&stored, now)).await?;
        Ok(answer(
            &redirect_uri,
            &[("code", code.expose())],
            state.as_deref(),
        ))
    }

    pub async fn token(
        &self,
        db: &Database,
        request: TokenRequest,
    ) -> Result<IssuedTokens, TokenRefusal> {
        let client_id = request.client_id.ok_or(TokenRefusal::ClientMissing)?;
        let grant_type = request
            .grant_type
            .as_deref()
            .and_then(GrantType::from_code)
            .ok_or(TokenRefusal::GrantType)?;
        let required = |value: Option<String>, parameter| {
            value
                .filter(|value| !value.is_empty())
                .ok_or(TokenRefusal::Missing(parameter))
        };
        let now = self.now();
        match grant_type {
            GrantType::AuthorizationCode => {
                let code = required(request.code, TokenParameter::Code)?;
                let redirect_uri = required(request.redirect_uri, TokenParameter::RedirectUri)?;
                let verifier = required(request.code_verifier, TokenParameter::CodeVerifier)?;
                if !usable_verifier(&verifier) {
                    return Err(TokenRefusal::VerifierInvalid);
                }
                let presented = PresentedCode {
                    code_hash: hash_api_key(&code),
                    client_id,
                    redirect_uri,
                    code_challenge: s256_challenge(&verifier),
                };
                let (access_token, refresh_token, pair) = self.new_pair(now)?;
                let scope = blocking(db, move |db| db.exchange_oauth_code(&presented, &pair, now))
                    .await?
                    .map_err(|refusal| {
                        if refusal == CodeRefusal::Reused {
                            tracing::warn!(
                                "an OAuth code was used twice; the link it made is removed"
                            );
                        }
                        TokenRefusal::Code(refusal)
                    })?;
                Ok(IssuedTokens {
                    access_token,
                    refresh_token,
                    scope,
                })
            }
            GrantType::RefreshToken => {
                let presented = required(request.refresh_token, TokenParameter::RefreshToken)?;
                let hash = hash_api_key(&presented);
                let (access_token, refresh_token, pair) = self.new_pair(now)?;
                let scope = blocking(db, move |db| {
                    db.rotate_oauth_tokens(&client_id, &hash, &pair, now)
                })
                .await?
                .map_err(|refusal| {
                    if refusal == RefreshRefusal::Reused {
                        tracing::warn!(
                            "an OAuth refresh token was used twice; its link is removed"
                        );
                    }
                    TokenRefusal::Refresh(refusal)
                })?;
                Ok(IssuedTokens {
                    access_token,
                    refresh_token,
                    scope,
                })
            }
        }
    }

    // Removes the link `token` belongs to, when it was issued to `client_id`.
    pub async fn revoke(
        &self,
        db: &Database,
        client_id: String,
        token: &str,
    ) -> Result<RevocationOutcome, Failure> {
        let hash = hash_api_key(token);
        let presented = if is_token(token, ACCESS_PREFIX) {
            PresentedToken::Access(hash)
        } else if is_token(token, REFRESH_PREFIX) {
            PresentedToken::Refresh(hash)
        } else {
            return Ok(RevocationOutcome::UnknownToken);
        };
        blocking(db, move |db| db.revoke_oauth_token(&client_id, presented)).await
    }

    // The link `bearer` speaks for, `None` when it is no live access token.
    // Anything not shaped like one costs nothing.
    pub async fn access_grant(
        &self,
        db: &Database,
        bearer: &str,
    ) -> Result<Option<AccessGrant>, Failure> {
        if !is_token(bearer, ACCESS_PREFIX) {
            return Ok(None);
        }
        let hash = hash_api_key(bearer);
        let now = self.now();
        blocking(db, move |db| db.oauth_access_grant(&hash, now)).await
    }

    // One page of the links that can still be used, newest first.
    pub async fn connected_apps(
        &self,
        db: &Database,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ConnectedApp>, Failure> {
        let now = self.now();
        blocking(db, move |db| db.oauth_connected_apps(limit, offset, now)).await
    }

    fn random(&self, bytes: usize) -> Result<String, Failure> {
        random_urlsafe(self.0.random.as_ref(), bytes).map_err(|_: OidcError| {
            let failure = Failure::Random;
            failure.log();
            failure
        })
    }

    fn new_pair(&self, now: i64) -> Result<(Secret, Secret, NewTokenPair), Failure> {
        let access = Secret::new(format!("{ACCESS_PREFIX}{}", self.random(SECRET_BYTES)?));
        let refresh = Secret::new(format!("{REFRESH_PREFIX}{}", self.random(SECRET_BYTES)?));
        let pair = NewTokenPair {
            access_hash: hash_api_key(access.expose()),
            refresh_hash: hash_api_key(refresh.expose()),
            access_expires_at: now + ACCESS_TOKEN_TTL_SECS,
            refresh_expires_at: now + REFRESH_TOKEN_TTL_SECS,
        };
        Ok((access, refresh, pair))
    }
}

// The app a request names, once its return address is one it registered.
pub async fn registered_client(
    db: &Database,
    client_id: Option<&str>,
    redirect_uri: Option<&str>,
) -> Result<StoredClient, ClientRefusal> {
    let id = client_id.ok_or(ClientRefusal::UnknownClient)?.to_owned();
    let client = blocking(db, move |db| db.oauth_client(&id))
        .await?
        .ok_or(ClientRefusal::UnknownClient)?;
    if !redirect_uri.is_some_and(|asked| client.redirect_uris.iter().any(|uri| uri == asked)) {
        return Err(ClientRefusal::RedirectMismatch);
    }
    Ok(client)
}

// The host of a registered address, with its port when it names one.
pub fn uri_host(uri: &str) -> String {
    let Ok(url) = Url::parse(uri) else {
        return String::new();
    };
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}

// The scope and challenge of a request that may have a code.
fn authorizable(
    request: AuthorizationRequest,
    approved: bool,
) -> Result<(OauthScope, String), AuthorizationRefusal> {
    if request.response_type.as_deref() != Some(RESPONSE_TYPE) {
        return Err(AuthorizationRefusal::ResponseType);
    }
    let scope = request
        .scope
        .as_deref()
        .and_then(OauthScope::from_code)
        .ok_or(AuthorizationRefusal::Scope)?;
    if request.code_challenge_method.as_deref() != Some(CHALLENGE_METHOD) {
        return Err(AuthorizationRefusal::ChallengeMethod);
    }
    let challenge = request
        .code_challenge
        .filter(|challenge| is_encoded_secret(challenge))
        .ok_or(AuthorizationRefusal::Challenge)?;
    if request
        .state
        .is_some_and(|state| state.len() > MAX_STATE_BYTES)
    {
        return Err(AuthorizationRefusal::StateTooLong);
    }
    if !approved {
        return Err(AuthorizationRefusal::Denied);
    }
    Ok((scope, challenge))
}

// `redirect_uri` as registered, with the answer added to its query.
fn answer(redirect_uri: &str, pairs: &[(&str, &str)], state: Option<&str>) -> String {
    let mut encoder = Url::parse("http://localhost/").expect("a fixed address parses");
    encoder
        .query_pairs_mut()
        .extend_pairs(pairs)
        .extend_pairs(state.map(|state| ("state", state)));
    let separator = if redirect_uri.contains('?') { '&' } else { '?' };
    format!(
        "{redirect_uri}{separator}{}",
        encoder.query().unwrap_or_default()
    )
}

fn readable_text(text: &str, max_chars: usize) -> bool {
    !text.trim().is_empty()
        && text.chars().count() <= max_chars
        && !text.chars().any(char::is_control)
}

// Compared and handed back as written, so it holds only characters an
// address may.
fn usable_uri(uri: &str) -> bool {
    uri.len() <= MAX_URI_BYTES
        && uri.bytes().all(|byte| byte.is_ascii_graphic())
        && Url::parse(uri).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some_and(|host| !host.is_empty())
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
        })
}

fn is_base64url(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')
}

fn is_encoded_secret(text: &str) -> bool {
    text.len() == ENCODED_SECRET_LEN && text.bytes().all(is_base64url)
}

fn is_token(text: &str, prefix: &str) -> bool {
    text.strip_prefix(prefix).is_some_and(is_encoded_secret)
}

fn usable_verifier(verifier: &str) -> bool {
    (43..=128).contains(&verifier.len())
        && verifier
            .bytes()
            .all(|byte| is_base64url(byte) || matches!(byte, b'.' | b'~'))
}

async fn blocking<T: Send + 'static>(
    db: &Database,
    work: impl FnOnce(&Database) -> Result<T, StateError> + Send + 'static,
) -> Result<T, Failure> {
    let db = db.clone();
    let failure = match tokio::task::spawn_blocking(move || work(&db)).await {
        Ok(Ok(value)) => return Ok(value),
        Ok(Err(error)) => Failure::Storage(error),
        Err(_) => Failure::Stopped,
    };
    failure.log();
    Err(failure)
}
