// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One OpenID Connect provider: it caches the discovery document and the key
// set, holds no sign-in state, and returns verified facts.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use jsonwebtoken::DecodingKey;
use tokio::sync::Mutex;
use url::Url;

use crate::claims::{GroupsClaim, GroupsClaimName, read_groups};
use crate::client::{self, ClientConfig};
use crate::error::{Endpoint, OidcError};
use crate::http::{OidcHttp, get, parse_client_url};
use crate::keys::{JWKS_LIMIT, KeySet, SigningAlgorithm};
use crate::metadata::{self, DISCOVERY_LIMIT, ProviderMetadata};
use crate::pkce::RandomSource;
use crate::secret::Secret;
use crate::token::{self, BackChannelLogout, IdTokenClaims, IdTokenExpectations};

// How long a fetched discovery document is used, in seconds.
pub const METADATA_TTL_SECS: i64 = 60 * 60;
// How long a fetched key set is used, in seconds.
pub const JWKS_TTL_SECS: i64 = 60 * 60;
// The shortest time between two key set fetches made because a token named
// an unknown key, in seconds.
pub const JWKS_MIN_REFRESH_SECS: i64 = 60;
// After a failed discovery or key set fetch, how long no new fetch of that
// document is made, in seconds. Callers in that window get
// `OidcError::ProviderUnavailable` without a request.
pub const FETCH_RETRY_AFTER_SECS: i64 = 5;
// How long past its fetch a key set is still used while refreshing it
// fails, in seconds, so an outage does not stop tokens signed with keys
// already held from verifying.
pub const JWKS_MAX_STALE_SECS: i64 = 24 * 60 * 60;
// The largest UserInfo answer accepted.
pub const USERINFO_LIMIT: usize = 1024 * 1024;
// Random bytes behind a `nonce`.
const NONCE_RANDOM_BYTES: usize = 32;

// Scopes always requested.
const BASE_SCOPES: [&str; 3] = ["openid", "profile", "email"];
// Requested when the provider lists it.
const GROUPS_SCOPE: &str = "groups";

// The settings of one provider, as the operator entered them.
#[derive(Debug, Clone)]
pub struct ProviderSettings {
    pub issuer: String,
    pub client_id: String,
    pub client_secret: Secret,
    pub extra_scopes: Vec<String>,
    pub groups_claim: GroupsClaimName,
}

// Whether the caller's gate reads the groups claim. UserInfo is asked only
// when it does and the ID token lacks the claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupsUse {
    Needed,
    NotNeeded,
}

// A started sign-in.
pub struct SignInStart {
    // Where to send the browser.
    pub url: Url,
    // What the caller keeps, on the server and single use, until the
    // callback.
    pub pending: PendingSignIn,
}

impl std::fmt::Debug for SignInStart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignInStart")
            .field("url", &crate::http::RedactedUrl(&self.url))
            .field("pending", &self.pending)
            .finish()
    }
}

// The values of a started sign-in that the callback is checked against.
#[derive(Debug, Clone)]
pub struct PendingSignIn {
    pub state: Secret,
    pub nonce: Secret,
    pub code_verifier: Secret,
    // The callback address sent to the provider; the code exchange repeats it.
    pub redirect_uri: Url,
}

// A verified person at the provider: `issuer` plus `subject`, and what the
// groups claim said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedIdentity {
    pub issuer: String,
    pub subject: String,
    pub groups: GroupsClaim,
    // Whether UserInfo was asked for the groups claim.
    pub used_userinfo: bool,
}

struct Cached<T> {
    fetched_at: i64,
    value: T,
}

impl<T> Cached<T> {
    fn fresh(&self, now: i64, ttl: i64) -> bool {
        now >= self.fetched_at && now - self.fetched_at < ttl
    }
}

// Whether a fetch that failed at `failed_at` still holds off a new one.
fn backing_off(failed_at: Option<i64>, now: i64) -> bool {
    failed_at.is_some_and(|failed| now >= failed && now - failed < FETCH_RETRY_AFTER_SECS)
}

#[derive(Default)]
struct MetadataCache {
    entry: Option<Cached<Arc<ProviderMetadata>>>,
    failed_at: Option<i64>,
}

#[derive(Default)]
struct KeyCache {
    set: Option<Cached<(Url, Arc<KeySet>)>>,
    // When the last fetch that returned (with keys or an error) was made.
    last_fetch: Option<i64>,
    failed_at: Option<i64>,
}

impl KeyCache {
    // The held set for `jwks_uri` if it is no older than `max_age`.
    fn held(&self, jwks_uri: &Url, now: i64, max_age: i64) -> Option<Arc<KeySet>> {
        self.set
            .as_ref()
            .filter(|entry| entry.fresh(now, max_age) && entry.value.0 == *jwks_uri)
            .map(|entry| Arc::clone(&entry.value.1))
    }
}

// One OpenID Connect provider.
pub struct OidcProvider {
    issuer: String,
    client: ClientConfig,
    extra_scopes: Vec<String>,
    groups_claim: GroupsClaimName,
    metadata: Mutex<MetadataCache>,
    keys: Mutex<KeyCache>,
}

impl std::fmt::Debug for OidcProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcProvider")
            .field("issuer", &self.issuer)
            .field("client_id", &self.client.client_id())
            .finish_non_exhaustive()
    }
}

impl OidcProvider {
    pub fn new(settings: ProviderSettings) -> Result<Self, OidcError> {
        metadata::parse_issuer(&settings.issuer)?;
        for scope in &settings.extra_scopes {
            client::validate_scope(scope)?;
        }
        let client = ClientConfig::new(&settings.client_id, settings.client_secret)?;
        Ok(Self {
            issuer: settings.issuer.trim().to_string(),
            client,
            extra_scopes: settings.extra_scopes,
            groups_claim: settings.groups_claim,
            metadata: Mutex::new(MetadataCache::default()),
            keys: Mutex::new(KeyCache::default()),
        })
    }

    // The provider's metadata, from the cache while it is fresh. Concurrent
    // callers share one fetch. A failed fetch is never kept as a result; for
    // `FETCH_RETRY_AFTER_SECS` after it, callers get
    // `OidcError::ProviderUnavailable` without a request.
    pub async fn metadata(
        &self,
        http: &dyn OidcHttp,
        now: SystemTime,
    ) -> Result<Arc<ProviderMetadata>, OidcError> {
        let now = unix(now);
        let mut cache = self.metadata.lock().await;
        if let Some(entry) = cache.entry.as_ref()
            && entry.fresh(now, METADATA_TTL_SECS)
        {
            return Ok(Arc::clone(&entry.value));
        }
        if backing_off(cache.failed_at, now) {
            return Err(OidcError::ProviderUnavailable {
                endpoint: Endpoint::Discovery,
            });
        }
        self.refresh_metadata(http, now, &mut cache).await
    }

    // Fetches discovery and the key set afresh, for a settings check, even
    // inside a retry wait. The error names the failing step through
    // `OidcError::endpoint`.
    pub async fn check(
        &self,
        http: &dyn OidcHttp,
        now: SystemTime,
    ) -> Result<Arc<ProviderMetadata>, OidcError> {
        let at = unix(now);
        let fetched = {
            let mut cache = self.metadata.lock().await;
            self.refresh_metadata(http, at, &mut cache).await?
        };
        let mut keys = self.keys.lock().await;
        self.fetch_keys(http, &fetched.jwks_uri, at, &mut keys)
            .await?;
        Ok(fetched)
    }

    // Fetches discovery into `cache`. The outcome is recorded only once the
    // fetch returns, so a dropped request records nothing.
    async fn refresh_metadata(
        &self,
        http: &dyn OidcHttp,
        now: i64,
        cache: &mut MetadataCache,
    ) -> Result<Arc<ProviderMetadata>, OidcError> {
        match self.fetch_metadata(http).await {
            Ok(fetched) => {
                let fetched = Arc::new(fetched);
                cache.entry = Some(Cached {
                    fetched_at: now,
                    value: Arc::clone(&fetched),
                });
                cache.failed_at = None;
                Ok(fetched)
            }
            Err(error) => {
                cache.failed_at = Some(now);
                Err(error)
            }
        }
    }

    // The scopes a sign-in asks for: `openid profile email`, `groups` when
    // the provider lists it, then the extra scopes.
    pub fn scopes(&self, metadata: &ProviderMetadata) -> Vec<String> {
        let mut scopes: Vec<String> = BASE_SCOPES.iter().map(|s| (*s).to_string()).collect();
        if metadata.supports_scope(GROUPS_SCOPE) {
            scopes.push(GROUPS_SCOPE.to_string());
        }
        scopes.extend(self.extra_scopes.iter().cloned());
        scopes
    }

    // Starts a sign-in: the authorization code request with PKCE S256,
    // `state` and `nonce`. The provider returns the browser to
    // `redirect_uri`.
    pub async fn start_sign_in(
        &self,
        http: &dyn OidcHttp,
        redirect_uri: &str,
        random: &dyn RandomSource,
        now: SystemTime,
    ) -> Result<SignInStart, OidcError> {
        let redirect_uri = parse_client_url(redirect_uri, OidcError::RedirectUriInvalid)?;
        let metadata = self.metadata(http, now).await?;
        let nonce = Secret::new(crate::pkce::random_urlsafe(random, NONCE_RANDOM_BYTES)?);
        let start = client::authorization_url(
            &metadata.authorization_server(),
            &self.client,
            &redirect_uri,
            &self.scopes(&metadata),
            &[("nonce", nonce.expose())],
            random,
        )?;
        Ok(SignInStart {
            url: start.url,
            pending: PendingSignIn {
                state: start.state,
                nonce,
                code_verifier: start.code_verifier,
                redirect_uri,
            },
        })
    }

    // Completes a sign-in from the callback's query parameters: checks the
    // response, exchanges the code, verifies the ID token and, when the
    // caller needs groups the ID token lacks, asks UserInfo.
    pub async fn finish_sign_in(
        &self,
        http: &dyn OidcHttp,
        callback: &[(String, String)],
        pending: &PendingSignIn,
        groups_use: GroupsUse,
        now: SystemTime,
    ) -> Result<VerifiedIdentity, OidcError> {
        let metadata = self.metadata(http, now).await?;
        let server = metadata.authorization_server();
        let code = client::read_callback(&server, callback, &pending.state)?;
        let mut tokens = client::exchange_code(
            http,
            &server,
            &self.client,
            &pending.redirect_uri,
            &code,
            &pending.code_verifier,
        )
        .await?;
        let id_token = tokens
            .take_extra_string("id_token")
            .ok_or(OidcError::TokenResponseInvalid)?;
        let claims = self
            .verify_id_token(
                http,
                id_token.expose(),
                &IdTokenExpectations {
                    nonce: &pending.nonce,
                    access_token: Some(&tokens.access_token),
                },
                now,
            )
            .await?;

        let mut identity = VerifiedIdentity {
            groups: read_groups(&claims.claims, &self.groups_claim),
            issuer: claims.issuer,
            subject: claims.subject,
            used_userinfo: false,
        };
        if groups_use == GroupsUse::Needed
            && identity.groups == GroupsClaim::Absent
            && let Some(endpoint) = metadata.userinfo_endpoint.as_ref()
        {
            let userinfo = self
                .userinfo(http, endpoint, &tokens.access_token, &identity.subject)
                .await?;
            identity.groups = read_groups(&userinfo, &self.groups_claim);
            identity.used_userinfo = true;
        }
        Ok(identity)
    }

    // Verifies an ID token: allowed algorithm, signature against the
    // provider's keys, issuer, audience, `azp`, expiry, `iat`, `nbf`,
    // nonce, and `at_hash` when present.
    pub async fn verify_id_token(
        &self,
        http: &dyn OidcHttp,
        id_token: &str,
        expected: &IdTokenExpectations<'_>,
        now: SystemTime,
    ) -> Result<IdTokenClaims, OidcError> {
        let metadata = self.metadata(http, now).await?;
        let header = token::read_header(id_token, &metadata.signing_algorithms)?;
        let keys = self
            .keys_for(http, &metadata, header.kid.as_deref(), header.alg, now)
            .await?;
        let claims = token::verify_signature(id_token, &keys, header.alg)?;
        token::check_id_token(
            &header,
            claims,
            &metadata.issuer,
            self.client.client_id(),
            expected,
            unix(now),
        )
    }

    // Verifies a back-channel logout token (Back-Channel Logout 1.0
    // section 2.6). Refusing a repeated `jti` is the caller's: it is
    // returned with how long to remember it.
    pub async fn verify_logout_token(
        &self,
        http: &dyn OidcHttp,
        logout_token: &str,
        now: SystemTime,
    ) -> Result<BackChannelLogout, OidcError> {
        let metadata = self.metadata(http, now).await?;
        let header = token::read_header(logout_token, &metadata.signing_algorithms)?;
        let keys = self
            .keys_for(http, &metadata, header.kid.as_deref(), header.alg, now)
            .await?;
        let claims = token::verify_signature(logout_token, &keys, header.alg)?;
        token::check_logout_token(
            &header,
            &claims,
            &metadata.issuer,
            self.client.client_id(),
            unix(now),
        )
    }

    async fn fetch_metadata(&self, http: &dyn OidcHttp) -> Result<ProviderMetadata, OidcError> {
        let url = metadata::discovery_url(&self.issuer)?;
        let response = get(http, &url, Endpoint::Discovery, DISCOVERY_LIMIT, None).await?;
        if response.status != 200 {
            return Err(OidcError::ProviderHttpStatus {
                endpoint: Endpoint::Discovery,
                status: response.status,
            });
        }
        metadata::parse_metadata(&self.issuer, &response.json_object(Endpoint::Discovery)?)
    }

    // Fetches the key set into `cache`. The attempt is recorded only once
    // the fetch returns, with keys or an error, so a dropped request does
    // not hold off the next refresh. A failure never replaces held keys.
    async fn fetch_keys(
        &self,
        http: &dyn OidcHttp,
        jwks_uri: &Url,
        now: i64,
        cache: &mut KeyCache,
    ) -> Result<Arc<KeySet>, OidcError> {
        let fetched = self.download_keys(http, jwks_uri).await;
        cache.last_fetch = Some(now);
        match fetched {
            Ok(set) => {
                let set = Arc::new(set);
                cache.set = Some(Cached {
                    fetched_at: now,
                    value: (jwks_uri.clone(), Arc::clone(&set)),
                });
                cache.failed_at = None;
                Ok(set)
            }
            Err(error) => {
                cache.failed_at = Some(now);
                Err(error)
            }
        }
    }

    async fn download_keys(
        &self,
        http: &dyn OidcHttp,
        jwks_uri: &Url,
    ) -> Result<KeySet, OidcError> {
        let response = get(http, jwks_uri, Endpoint::Jwks, JWKS_LIMIT, None).await?;
        if response.status != 200 {
            return Err(OidcError::ProviderHttpStatus {
                endpoint: Endpoint::Jwks,
                status: response.status,
            });
        }
        KeySet::parse(&response.body)
    }

    // The keys a token may be checked against. A set past its lifetime is
    // refetched; while that fails it is still used, up to
    // `JWKS_MAX_STALE_SECS` after its fetch. An unknown key fetches the
    // set again at most once per `JWKS_MIN_REFRESH_SECS`, so a stream of
    // bad tokens cannot hammer the provider. Concurrent callers share one
    // fetch.
    async fn keys_for(
        &self,
        http: &dyn OidcHttp,
        metadata: &ProviderMetadata,
        kid: Option<&str>,
        alg: SigningAlgorithm,
        now: SystemTime,
    ) -> Result<Vec<DecodingKey>, OidcError> {
        let now = unix(now);
        let jwks_uri = &metadata.jwks_uri;
        let mut cache = self.keys.lock().await;
        let current = match cache.held(jwks_uri, now, JWKS_TTL_SECS) {
            Some(set) => set,
            None => {
                let stale = cache.held(jwks_uri, now, JWKS_MAX_STALE_SECS);
                if backing_off(cache.failed_at, now) {
                    stale.ok_or(OidcError::ProviderUnavailable {
                        endpoint: Endpoint::Jwks,
                    })?
                } else {
                    match self.fetch_keys(http, jwks_uri, now, &mut cache).await {
                        Ok(set) => set,
                        Err(error) => stale.ok_or(error)?,
                    }
                }
            }
        };
        let candidates = current.candidates(kid, alg);
        if !candidates.is_empty() {
            return Ok(candidates);
        }
        let may_refresh = cache
            .last_fetch
            .is_none_or(|last| now < last || now - last >= JWKS_MIN_REFRESH_SECS);
        if !may_refresh {
            return Err(OidcError::KeyUnknown);
        }
        if backing_off(cache.failed_at, now) {
            return Err(OidcError::ProviderUnavailable {
                endpoint: Endpoint::Jwks,
            });
        }
        let refreshed = self.fetch_keys(http, jwks_uri, now, &mut cache).await?;
        let candidates = refreshed.candidates(kid, alg);
        if candidates.is_empty() {
            return Err(OidcError::KeyUnknown);
        }
        Ok(candidates)
    }

    async fn userinfo(
        &self,
        http: &dyn OidcHttp,
        endpoint: &Url,
        access_token: &Secret,
        subject: &str,
    ) -> Result<token::Object, OidcError> {
        let response = get(
            http,
            endpoint,
            Endpoint::UserInfo,
            USERINFO_LIMIT,
            Some(access_token),
        )
        .await?;
        if response.status != 200 {
            return Err(OidcError::ProviderHttpStatus {
                endpoint: Endpoint::UserInfo,
                status: response.status,
            });
        }
        if response.content_type_is("application/jwt") {
            return Err(OidcError::UserInfoFormatUnsupported);
        }
        let claims = response.json_object(Endpoint::UserInfo)?;
        // OpenID Connect Core 5.3.2: the sub must match exactly, or the
        // answer must not be used.
        match claims.get("sub") {
            Some(weaver_json::Value::String(sub)) if sub == subject => Ok(claims),
            _ => Err(OidcError::UserInfoSubjectMismatch),
        }
    }
}

fn unix(now: SystemTime) -> i64 {
    now.duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX)
    })
}
