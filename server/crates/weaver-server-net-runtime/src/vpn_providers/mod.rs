// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The VPN provider seam. Each provider is one module implementing
// [`VpnProvider`]; it turns its provider's server list into
// [`ProviderServer`] rows and, where the provider has one, runs its sign-in.
// [`BuiltinProvider`] is the closed list of providers Weaver ships. Nothing
// outside a provider's module knows its hosts, headers or formats.
//
// Adding a provider: one module here implementing the trait, one variant of
// `BuiltinProvider`, and, for a server flag no provider set before, one
// column of `vpn_provider_servers`.

pub use weaver_server_net::vpn_providers::*;
// For a provider implemented outside this crate.
pub use async_trait::async_trait;

pub mod airvpn;
pub mod fastestvpn;
pub mod ivpn;
pub mod mullvad;
pub mod nordvpn;
pub mod persistence;
pub mod pia;
mod pinned_tls;
pub mod protonvpn;
pub mod surfshark;
pub mod windscribe;
pub use persistence::{
    VpnCityOption, VpnCountryOption, VpnProvidersPersistenceQueries, VpnProxyLink,
};
pub use pinned_tls::PinnedCertificate;

use crate::proxies::{
    Consumer, FetchFailure, FetchFailureKind, FetchOptions, ProxyRuntime, read_body, routed_fetch,
};
use std::sync::Arc;
use std::time::Duration;

// The words one field of a provider's list takes that Weaver reads, each
// once. A word not listed, and a field left out, is `Other`.
macro_rules! provider_words {
    ($name:ident { $($word:ident => $said:literal,)* }) => {
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
        #[serde(from = "String")]
        enum $name {
            $($word,)*
            #[default]
            Other,
        }
        impl From<String> for $name {
            fn from(word: String) -> Self {
                match word.as_str() {
                    $($said => Self::$word,)*
                    _ => Self::Other,
                }
            }
        }
    };
}
pub(crate) use provider_words;

// What a provider's sign-in is handed. Every field is the operator's own,
// typed for this one attempt: none is stored or logged.
#[derive(Clone, Default)]
pub struct SignInRequest {
    // The account's name at the provider: an email or a username.
    pub username: String,
    pub password: String,
    pub totp: Option<String>,
    pub verification: Option<VerificationAnswer>,
}

impl std::fmt::Debug for SignInRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SignInRequest([REDACTED])")
    }
}

// A check the provider offers, in the provider's own word. Opaque: Weaver
// hands it back as it came and never decides by it. What Weaver decides by is
// the `VerificationKind` the provider's module reads it as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationMethodId(String);

impl VerificationMethodId {
    pub fn new(word: String) -> Self {
        Self(word)
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn into_string(self) -> String {
        self.0
    }
}

// What a check asks of the operator, as far as Weaver tells checks apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationKind {
    Captcha,
    Email,
    // A check Weaver does not know. It is offered and answered as any other.
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationMethod {
    pub id: VerificationMethodId,
    pub kind: VerificationKind,
}

// The answer to a verification the provider asked for: the token the page
// the operator opened produced, and the check it answers.
#[derive(Clone, PartialEq, Eq)]
pub struct VerificationAnswer {
    pub token: String,
    pub method: VerificationMethodId,
}

// How far a sign-in got.
#[derive(Debug, Clone, PartialEq)]
pub enum SignInOutcome {
    Session(SessionBlob),
    // The account has a second factor; the same request again with a code.
    TotpRequired,
    // The provider wants the operator to prove they are a person at `url`
    // first; the same request again with the answer.
    VerificationRequired {
        url: String,
        token: String,
        methods: Vec<VerificationMethod>,
    },
}

// What came of asking for the session to use next.
#[derive(Debug, Clone, PartialEq)]
pub enum Renewal {
    // The session serves as it is.
    Serves,
    // This one takes its place.
    Replaced(SessionBlob),
    // None serves now. What was replaced before the refusal is kept all the
    // same: the provider may have ended what it took the place of.
    Refused {
        replaced: Option<SessionBlob>,
        refusal: VpnProviderRefusal,
    },
}

// A key to register for one proxy: where in the account's list, and what the
// proxy dials now, when it exists already.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TunnelRequest {
    pub endpoint: String,
    pub current_host: Option<String>,
}

// One VPN provider.
#[async_trait::async_trait]
pub trait VpnProvider: Send + Sync {
    fn descriptor(&self) -> &'static ProviderDescriptor;

    // Opens a session, for a provider whose descriptor names a sign-in.
    async fn sign_in(
        &self,
        _http: &dyn ProviderHttp,
        _request: SignInRequest,
    ) -> Result<SignInOutcome, VpnProviderRefusal> {
        Err(VpnProviderRefusal::SignInNotSupported)
    }

    // Renews `session`, for a provider that replaces one before it runs out.
    // One the provider no longer takes is refused as `SessionRejected`.
    async fn renew_session(&self, _http: &dyn ProviderHttp, _session: &SessionBlob) -> Renewal {
        Renewal::Serves
    }

    // Registers a new key for each request, for a provider whose descriptor
    // says its tunnels are registered. The answers are in the requests'
    // order, and one that failed fails no other; a session the provider
    // rejects fails them all.
    async fn register_tunnels(
        &self,
        _http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
        _requests: &[TunnelRequest],
    ) -> Result<Vec<Result<RegisteredTunnel, VpnProviderRefusal>>, VpnProviderRefusal> {
        Err(VpnProviderRefusal::ServerNotFound)
    }

    // The provider's WireGuard servers. A session the provider rejects, or
    // one in a format it cannot read, is `SessionRejected`.
    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal>;
}

// The code that reaches `provider`.
fn implementation(provider: BuiltinProvider) -> Arc<dyn VpnProvider> {
    match provider {
        BuiltinProvider::AirVpn => Arc::new(airvpn::AirVpn),
        BuiltinProvider::FastestVpn => Arc::new(fastestvpn::FastestVpn),
        BuiltinProvider::Ivpn => Arc::new(ivpn::Ivpn),
        BuiltinProvider::Mullvad => Arc::new(mullvad::Mullvad),
        BuiltinProvider::NordVpn => Arc::new(nordvpn::NordVpn),
        BuiltinProvider::Pia => Arc::new(pia::Pia::default()),
        BuiltinProvider::ProtonVpn => Arc::new(protonvpn::ProtonVpn::default()),
        BuiltinProvider::Surfshark => Arc::new(surfshark::Surfshark),
        BuiltinProvider::Windscribe => Arc::new(windscribe::Windscribe),
    }
}

// The providers an instance offers, by id. The server builds it from
// [`BuiltinProvider`]; tests may build one with their own.
#[derive(Clone)]
pub struct VpnProviderRegistry(Vec<Arc<dyn VpnProvider>>);

impl VpnProviderRegistry {
    pub fn builtin() -> Self {
        Self::new(BuiltinProvider::ALL.map(implementation).to_vec())
    }
    pub fn new(providers: Vec<Arc<dyn VpnProvider>>) -> Self {
        Self(providers)
    }
    pub fn get(&self, id: BuiltinProvider) -> Option<&Arc<dyn VpnProvider>> {
        self.0
            .iter()
            .find(|provider| provider.descriptor().id == id)
    }
    pub fn require(
        &self,
        id: BuiltinProvider,
    ) -> Result<&Arc<dyn VpnProvider>, VpnProviderRefusal> {
        self.get(id).ok_or(VpnProviderRefusal::ProviderUnknown)
    }
    pub fn all(&self) -> impl Iterator<Item = &Arc<dyn VpnProvider>> {
        self.0.iter()
    }
}

// Refuses a filter the provider's list cannot be narrowed by, or a text
// filter past its length.
pub fn check_filter(
    descriptor: &ProviderDescriptor,
    filter: &ServerFilter,
) -> Result<(), VpnProviderRefusal> {
    if filter
        .kinds()
        .iter()
        .any(|kind| !descriptor.filters.contains(kind))
    {
        return Err(VpnProviderRefusal::FilterUnsupported);
    }
    let texts = [
        &filter.country,
        &filter.region,
        &filter.city,
        &filter.name,
        &filter.isp,
        &filter.category,
    ];
    if texts
        .into_iter()
        .flatten()
        .any(|text| text.chars().count() > MAX_VPN_SERVER_TEXT_FILTER)
    {
        return Err(VpnProviderRefusal::FilterLength);
    }
    Ok(())
}

// One request a provider makes. Headers and the URL's query may carry a
// session: the type prints neither.
pub struct ProviderRequest {
    pub label: &'static str,
    pub url: String,
    pub method: ProviderMethod,
    pub headers: Vec<(&'static str, String)>,
    // The most body bytes read; a longer answer is refused unread.
    pub limit: u64,
    pub timeout: Duration,
    // The certificate the server must show, where the provider certifies its
    // servers itself; none for one the public roots certify.
    pub certificate: Option<PinnedCertificate>,
}

impl std::fmt::Debug for ProviderRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderRequest")
            .field("label", &self.label)
            .field("url", &self.url.split('?').next().unwrap_or_default())
            .finish_non_exhaustive()
    }
}

pub enum ProviderMethod {
    Get,
    // A JSON body. May carry a password: never printed.
    PostJson(Vec<u8>),
    PostForm(Vec<(&'static str, String)>),
}

impl ProviderRequest {
    pub fn get(label: &'static str, url: impl Into<String>, limit: u64) -> Self {
        Self {
            label,
            url: url.into(),
            method: ProviderMethod::Get,
            headers: Vec::new(),
            limit,
            timeout: PROVIDER_REQUEST_TIMEOUT,
            certificate: None,
        }
    }
}

pub const PROVIDER_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

// How providers reach their APIs. The server's is [`RoutedProviderHttp`];
// tests answer with canned responses.
#[async_trait::async_trait]
pub trait ProviderHttp: Send + Sync {
    async fn send(&self, request: ProviderRequest) -> Result<ProviderResponse, VpnProviderRefusal>;
}

// Requests on the Outbound route, failing closed as every routed fetch
// does: a route with no working path sends nothing.
pub struct RoutedProviderHttp {
    pub runtime: Arc<ProxyRuntime>,
}

const FALLBACK_USER_AGENT: &str = concat!("weaver/", env!("CARGO_PKG_VERSION"));

#[async_trait::async_trait]
impl ProviderHttp for RoutedProviderHttp {
    async fn send(&self, request: ProviderRequest) -> Result<ProviderResponse, VpnProviderRefusal> {
        let ProviderRequest {
            label,
            url,
            method,
            headers,
            limit,
            timeout,
            certificate,
        } = request;
        let url = reqwest::Url::parse(&url).map_err(|_| VpnProviderRefusal::Unreachable {
            host: String::new(),
        })?;
        if weaver_server_base::UrlScheme::of(url.scheme()) != weaver_server_base::UrlScheme::Https {
            return Err(VpnProviderRefusal::Unreachable {
                host: url.host_str().unwrap_or_default().to_owned(),
            });
        }
        let tls = certificate
            .as_ref()
            .map(pinned_tls::client_config)
            .transpose()?;
        let response = match method {
            ProviderMethod::Get if tls.is_none() => {
                let options = FetchOptions {
                    label,
                    timeout,
                    // A request that carries headers may carry a session,
                    // which goes to the host it was meant for and no other.
                    redirects: if headers.is_empty() { 3 } else { 0 },
                    user_agent: FALLBACK_USER_AGENT,
                    https_only: true,
                    allow_private_network: self.runtime.allow_private_network(),
                };
                routed_fetch(
                    &self.runtime,
                    Consumer::Outbound,
                    &url,
                    &options,
                    |builder, _, _| {
                        headers.iter().fold(builder, |builder, (name, value)| {
                            builder.header(*name, value)
                        })
                    },
                )
                .await
                .map_err(|failure| refused(label, &url, &failure))?
            }
            _ => {
                return routed_post(&self.runtime, label, &url, &method, &headers, limit, || {
                    let client = reqwest::Client::builder()
                        .timeout(timeout)
                        .user_agent(FALLBACK_USER_AGENT)
                        .redirect(reqwest::redirect::Policy::none())
                        .https_only(true);
                    match &tls {
                        Some(tls) => client.tls_backend_preconfigured(tls.clone()),
                        None => client,
                    }
                })
                .await;
            }
        };
        let status = response.status().as_u16();
        let body = read_body(response, limit)
            .await
            .map_err(|_| VpnProviderRefusal::BadResponse)?;
        Ok(ProviderResponse { status, body })
    }
}

// Sends `method` to `url` on the Outbound route with a client from `client`,
// a post with its body, and returns the answer read whole. The route's bridge carries
// the connection only while the operation runs, so the body is read there.
pub async fn routed_post(
    runtime: &ProxyRuntime,
    label: &'static str,
    url: &reqwest::Url,
    method: &ProviderMethod,
    headers: &[(&'static str, String)],
    limit: u64,
    client: impl Fn() -> reqwest::ClientBuilder,
) -> Result<ProviderResponse, VpnProviderRefusal> {
    routed_post_with(runtime, label, url, method, headers, limit, client, || {}).await
}

// [`routed_post`], calling `head_taken` once the answer's head is in and
// before its body is read.
#[cfg(any(test, feature = "test-support"))]
#[allow(clippy::too_many_arguments)]
pub async fn routed_post_seen(
    runtime: &ProxyRuntime,
    label: &'static str,
    url: &reqwest::Url,
    method: &ProviderMethod,
    headers: &[(&'static str, String)],
    limit: u64,
    client: impl Fn() -> reqwest::ClientBuilder,
    head_taken: impl FnOnce() + Send,
) -> Result<ProviderResponse, VpnProviderRefusal> {
    let once = std::sync::Mutex::new(Some(head_taken));
    let head_taken = || {
        if let Some(head_taken) = once.lock().ok().and_then(|mut once| once.take()) {
            head_taken();
        }
    };
    routed_post_with(
        runtime, label, url, method, headers, limit, client, head_taken,
    )
    .await
}

// [`routed_post`], calling `head_taken` between the answer's head coming
// in and its body being read.
#[allow(clippy::too_many_arguments)]
async fn routed_post_with(
    runtime: &ProxyRuntime,
    label: &'static str,
    url: &reqwest::Url,
    method: &ProviderMethod,
    headers: &[(&'static str, String)],
    limit: u64,
    client: impl Fn() -> reqwest::ClientBuilder,
    head_taken: impl Fn() + Sync,
) -> Result<ProviderResponse, VpnProviderRefusal> {
    let head_taken = &head_taken;
    let outcome =
        crate::proxies::with_routed_client(runtime, Consumer::Outbound, label, client, |client| {
            let mut builder = match method {
                ProviderMethod::Get => client.get(url.clone()),
                ProviderMethod::PostJson(_) | ProviderMethod::PostForm(_) => {
                    client.post(url.clone())
                }
            };
            for (name, value) in headers {
                builder = builder.header(*name, value);
            }
            builder = match method {
                ProviderMethod::PostJson(body) => builder
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body.clone()),
                ProviderMethod::PostForm(form) => builder
                    .header(
                        reqwest::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(form_body(form)),
                ProviderMethod::Get => builder,
            };
            async move {
                let response = builder.send().await?;
                head_taken();
                let status = response.status().as_u16();
                // A body that breaks off is a bad answer, not a failed
                // send: the request is not made again on another path.
                Ok::<_, reqwest::Error>((status, read_body(response, limit).await))
            }
        })
        .await;
    match outcome {
        Ok(Ok((status, Ok(body)))) => Ok(ProviderResponse { status, body }),
        Ok(Ok((_, Err(_)))) => Err(VpnProviderRefusal::BadResponse),
        // The route carried the request, and the provider failed it.
        Ok(Err(error)) => {
            let failure = FetchFailure::of_request(label, error);
            Err(refused(label, url, &failure))
        }
        Err(failure) => Err(refused(label, url, &failure)),
    }
}

// The refusal a provider request that failed of `failure` gives, logged
// with its cause. The host is the provider's API host, never a session.
fn refused(label: &'static str, url: &reqwest::Url, failure: &FetchFailure) -> VpnProviderRefusal {
    let host = url.host_str().unwrap_or_default().to_owned();
    tracing::warn!(
        request = label,
        %host,
        kind = ?failure.kind,
        error = %failure,
        "VPN provider request failed"
    );
    match failure.kind {
        FetchFailureKind::Resolve => VpnProviderRefusal::DnsFailed { host },
        FetchFailureKind::AddressRefused => VpnProviderRefusal::AddressRefused { host },
        FetchFailureKind::Tls => VpnProviderRefusal::TlsFailed { host },
        FetchFailureKind::TimedOut => VpnProviderRefusal::TimedOut { host },
        FetchFailureKind::Refused => VpnProviderRefusal::ConnectionRefused { host },
        FetchFailureKind::Connection => VpnProviderRefusal::ConnectionFailed { host },
        FetchFailureKind::Redirect => VpnProviderRefusal::Redirected { host },
        FetchFailureKind::NoRoute
        | FetchFailureKind::RoutesChanging
        | FetchFailureKind::Url
        | FetchFailureKind::I2pHostOffI2p
        | FetchFailureKind::OtherHostOnI2p
        | FetchFailureKind::HttpsOnI2p => VpnProviderRefusal::Unreachable { host },
    }
}

// `form` encoded as an HTML form posts it.
fn form_body(form: &[(&'static str, String)]) -> String {
    let mut url = reqwest::Url::parse("https://form.invalid/").expect("a static URL");
    url.query_pairs_mut()
        .extend_pairs(form.iter().map(|(key, value)| (*key, value.as_str())));
    url.query().unwrap_or_default().to_owned()
}

// The body of a successful answer, or the refusal for its status.
pub fn expect_ok(response: ProviderResponse) -> Result<Vec<u8>, VpnProviderRefusal> {
    if (200..300).contains(&response.status) {
        Ok(response.body)
    } else {
        Err(VpnProviderRefusal::ProviderError {
            status: response.status,
            code: None,
        })
    }
}

// Runs a parse of a large answer off the async runtime.
pub async fn parse_off_runtime<T, F>(parse: F) -> Result<T, VpnProviderRefusal>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, VpnProviderRefusal> + Send + 'static,
{
    tokio::task::spawn_blocking(parse)
        .await
        .map_err(|_| VpnProviderRefusal::BadResponse)?
}

// A JSON answer, or `BadResponse`.
pub fn decode_json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, VpnProviderRefusal> {
    weaver_json::from_slice(body).map_err(|_| VpnProviderRefusal::BadResponse)
}

// Fetches one list page with a GET and returns its body, or the refusal
// for its status.
pub async fn fetch_list(
    http: &dyn ProviderHttp,
    label: &'static str,
    url: impl Into<String>,
    limit: u64,
) -> Result<Vec<u8>, VpnProviderRefusal> {
    expect_ok(http.send(ProviderRequest::get(label, url, limit)).await?)
}

// The most a no-sign-in provider's list page may weigh.
pub const LIST_BODY_LIMIT: u64 = 64 * 1024 * 1024;

// A text field cut to the length a server row keeps.
pub fn bounded(text: &str) -> String {
    text.trim().chars().take(MAX_SERVER_TEXT).collect()
}

// A list cut to the length an account keeps, and its servers deduplicated
// by endpoint, the first kept.
pub fn finish_list(servers: Vec<ProviderServer>) -> Vec<ProviderServer> {
    let mut seen = std::collections::HashSet::with_capacity(servers.len());
    servers
        .into_iter()
        .filter(|server| !server.public_key.is_empty() && !server.endpoint().is_empty())
        .filter(|server| seen.insert(server.endpoint()))
        .take(MAX_SERVERS_PER_ACCOUNT)
        .map(|mut server| {
            server.categories.truncate(MAX_SERVER_CATEGORIES);
            server
        })
        .collect()
}

// A server with only the fields every list has; providers fill the rest.
pub fn base_server(hostname: &str, public_key: &str) -> ProviderServer {
    ProviderServer {
        entry_ipv4: None,
        entry_ipv6: None,
        hostname: bounded(hostname),
        name: String::new(),
        country_code: String::new(),
        country: String::new(),
        region: String::new(),
        city: String::new(),
        isp: String::new(),
        public_key: bounded(public_key),
        categories: Vec::new(),
        port_forward: false,
        free: false,
        secure_core: false,
        tor: false,
        stream: false,
        owned: false,
        dedicated: false,
    }
}

#[cfg(test)]
pub(crate) mod test_http;
#[cfg(test)]
mod tests;
