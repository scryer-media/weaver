// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use weaver_tunnel::{
    TunnelError, TunnelProvider, TunnelStream,
    bridge::{Bridge, ConnectionOutcome},
    pipe::{DialError, Resolution},
};

use super::{Consumer, FetchAttempt, ProxyRuntime};
use weaver_server_base::security::is_blocked_egress_ip;

// One concrete path an HTTP fetch can take: it resolves names the way its
// exit does, and dials the addresses the fetch pinned for a name.
#[async_trait::async_trait]
pub trait FetchPath: TunnelProvider {
    // The addresses `host` is reached at, as the path's exit resolves it, or
    // `Unresolved` when the exit proxy is handed the name.
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError>;
    // Pins the checked addresses a dial of `host` uses.
    fn pin(&self, host: &str, addresses: Vec<IpAddr>);
    fn budget(&self) -> Duration;
    // A response that came over this path failed while its body was read:
    // the destination's failure, not the path's.
    fn body_failed(&self) {}
}

pub struct FetchOptions {
    // Names the fetch in its errors.
    pub label: &'static str,
    // Bounds one route attempt, every redirect included.
    pub timeout: Duration,
    pub redirects: usize,
    pub user_agent: &'static str,
    pub https_only: bool,
    pub allow_private_network: bool,
}

// Why a path refused a destination before any request went out.
pub enum AdmitError {
    Url(String),
    // The path's resolver failed.
    Resolve(DialError),
    // The path's resolver found no address.
    Empty,
    // The host resolves to an address private destinations are refused at.
    Private,
}

pub struct Admitted {
    pub host: String,
    pub port: u16,
    // Empty when the exit proxy resolves the name.
    pub addresses: Vec<IpAddr>,
}

// Resolves the URL's host the way `path` will reach it, refuses a private
// address unless allowed, and pins what it checked on the path. An address
// named in the URL is always checked, whoever resolves names.
pub async fn admit(
    path: &dyn FetchPath,
    url: &reqwest::Url,
    allow_private_network: bool,
) -> Result<Admitted, AdmitError> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(AdmitError::Url("URL must use http or https".into()));
    }
    let host = url
        .host_str()
        .ok_or_else(|| AdmitError::Url("URL must include a host".into()))?
        .trim_matches(['[', ']'])
        .to_owned();
    let port = url
        .port_or_known_default()
        .ok_or_else(|| AdmitError::Url("invalid URL port".into()))?;
    let addresses = check_host(path, &host, allow_private_network).await?;
    Ok(Admitted {
        host,
        port,
        addresses,
    })
}

async fn check_host(
    path: &dyn FetchPath,
    host: &str,
    allow_private_network: bool,
) -> Result<Vec<IpAddr>, AdmitError> {
    match path.resolve(host).await.map_err(AdmitError::Resolve)? {
        Resolution::Addresses(addresses) => {
            if addresses.is_empty() {
                return Err(AdmitError::Empty);
            }
            if !allow_private_network && addresses.iter().any(|ip| is_blocked_egress_ip(*ip)) {
                return Err(AdmitError::Private);
            }
            path.pin(host, addresses.clone());
            Ok(addresses)
        }
        Resolution::Unresolved => Ok(Vec::new()),
    }
}

// A local SOCKS bridge onto `path`, up until it is dropped or revoked.
pub fn start_bridge(path: Arc<dyn FetchPath>) -> Result<Arc<Bridge>, String> {
    let budget = path.budget();
    bridge_onto(path, budget)
}

// A bridge onto `path`, with the path itself: a client pins on the path
// what it checked for a name, then hands the bridge the name, so whichever
// leg of the path dials is held to the checked addresses.
#[derive(Clone)]
pub struct PathBridge {
    pub bridge: Arc<Bridge>,
    pub path: Arc<dyn FetchPath>,
    // What keeps the bridge up: every client built on it holds this, so a
    // bridge that is let go once nothing holds it outlives its clients.
    pub keep: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl PathBridge {
    pub fn onto(path: Arc<dyn FetchPath>) -> Result<Self, String> {
        Ok(Self {
            bridge: start_bridge(path.clone())?,
            path,
            keep: None,
        })
    }
    pub async fn revoke(&self) {
        self.bridge.revoke().await;
    }
}

pub fn bridge_onto(
    provider: Arc<dyn TunnelProvider>,
    budget: Duration,
) -> Result<Arc<Bridge>, String> {
    let mut secret = [0u8; 32];
    getrandom::fill(&mut secret).map_err(|_| "could not generate bridge credentials")?;
    Bridge::start(
        &tokio::runtime::Handle::current(),
        provider,
        budget,
        ("weaver".into(), hex::encode(secret)),
    )
    .map_err(|e| e.to_string())
}

// The path's resolver knows the host by no address the path can dial.
#[derive(Debug)]
struct NoAddress {
    label: &'static str,
}

impl std::fmt::Display for NoAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} transport or routed DNS failed", self.label)
    }
}

impl std::error::Error for NoAddress {}

fn no_address(label: &'static str) -> DialError {
    DialError::Egress(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        NoAddress { label },
    ))
}

// A path for a client that follows redirects itself: each name is resolved
// and checked through the path, and pinned there, before it is dialed.
pub struct Checked {
    pub path: Arc<dyn FetchPath>,
    pub label: &'static str,
    pub allow_private_network: bool,
    // The path failed to resolve a name, which is evidence against the path.
    pub failure: std::sync::Mutex<Option<Arc<DialError>>>,
    // A name resolved to an address private destinations are refused at.
    pub refused: std::sync::atomic::AtomicBool,
}

impl Checked {
    fn take_failure(&self) -> Option<Arc<DialError>> {
        self.failure.lock().expect("checked path failure").take()
    }
    fn fail(&self, error: DialError) -> TunnelError {
        let error = Arc::new(error);
        *self.failure.lock().expect("checked path failure") = Some(error.clone());
        weaver_tunnel::HopFault::DialShared(error).engine()
    }
}

#[async_trait::async_trait]
impl TunnelProvider for Checked {
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.dial_observed(host, port, Arc::default()).await
    }
    async fn dial_observed(
        &self,
        host: &str,
        port: u16,
        observed: Arc<ConnectionOutcome>,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let label = self.label;
        let name = host.trim_matches(['[', ']']);
        match check_host(self.path.as_ref(), name, self.allow_private_network).await {
            Ok(_) => {}
            Err(AdmitError::Resolve(error)) => return Err(self.fail(error)),
            Err(AdmitError::Empty) => {
                return Err(self.fail(no_address(label)));
            }
            Err(AdmitError::Private) => {
                self.refused
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(weaver_tunnel::HopFault::DestinationNotAllowed {
                    label: label.to_string(),
                }
                .engine());
            }
            Err(AdmitError::Url(message)) => {
                return Err(weaver_tunnel::HopFault::Above(message.into()).engine());
            }
        }
        self.path.dial_observed(host, port, observed).await
    }
    fn describe(&self) -> String {
        self.path.describe()
    }
}

// Runs `operation` with a client whose every connection goes over one path
// of `consumer`'s route, trying the paths in the order the route tries them.
// The client follows redirects itself, and each name it dials is resolved
// and checked through the path first. The operation's own result ends the
// walk unless the path failed to carry it.
pub async fn with_routed_client<T, E, F, Fut>(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    label: &'static str,
    client: impl Fn() -> reqwest::ClientBuilder,
    operation: F,
) -> Result<Result<T, E>, FetchFailure>
where
    F: Fn(reqwest::Client) -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    walk(runtime, consumer, label, client, |client, _| {
        operation(client)
    })
    .await
}

// The walk of `with_routed_client`, whose operation is handed the attempt it
// is on beside its client.
async fn walk<T, E, F, Fut>(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    label: &'static str,
    client: impl Fn() -> reqwest::ClientBuilder,
    operation: F,
) -> Result<Result<T, E>, FetchFailure>
where
    F: Fn(reqwest::Client, Arc<FetchAttempt>) -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let status = runtime.route(consumer, Duration::from_secs(30))?;
    let attempts = runtime
        .network
        .fetch_attempts(consumer, status)
        .map_err(FetchFailure::no_route)?;
    // What the latest attempt that failed to carry the operation failed of.
    let mut failed = FetchFailureKind::NoRoute;
    // Whose failure that makes it: the destination's once a path was open.
    let mut at = FailedAt::Route;
    // Whether an attempt connected, and so may have asked something.
    let mut asked = false;
    for attempt in attempts {
        // A leg the route stopped running carries nothing more.
        if !attempt.leg_current() {
            continue;
        }
        let checked = Arc::new(Checked {
            path: attempt.clone(),
            label,
            allow_private_network: runtime.allow_private_network(),
            failure: Default::default(),
            refused: Default::default(),
        });
        #[expect(
            clippy::disallowed_methods,
            reason = "the client rides the attempt's bridge"
        )]
        let built = bridge_onto(checked.clone(), attempt.budget()).and_then(|bridge| {
            let builder = client();
            #[cfg(target_os = "android")]
            let builder = super::android_tls::configure(builder);
            let client = through_bridge(builder, &bridge)?
                .build()
                .map_err(|e| e.to_string())?;
            Ok((bridge, client))
        });
        let Ok((_bridge, client)) = built else {
            attempt.report(Some(&DialError::Egress(std::io::Error::other(format!(
                "{label} route bridge failed"
            )))));
            continue;
        };
        let result = tokio::select! {
            biased;
            _ = attempt.cancelled() => {
                asked |= attempt.carried();
                continue;
            }
            result = operation(client, attempt.clone()) => result,
        };
        asked |= attempt.carried();
        let failure = match checked.take_failure() {
            Some(error) => Some((error, FetchFailureKind::Resolve)),
            None => attempt.take_transport_error().map(|error| {
                let kind = FetchFailure::of_dial(&error);
                (error, kind)
            }),
        };
        match (result, failure) {
            (Err(_), Some((error, kind))) => {
                attempt.report(Some(&error));
                at = at.or(FailedAt::of(&error));
                if matches!(error.as_ref(), DialError::Fatal(_)) {
                    return Err(FetchFailure::new(kind, error.to_string())
                        .at(at)
                        .asked_if(asked));
                }
                failed = kind;
            }
            // The destination is refused whichever path reaches it.
            (Err(_), None) if checked.refused.load(std::sync::atomic::Ordering::Acquire) => {
                attempt.report(None);
                return Err(FetchFailure::new(
                    FetchFailureKind::AddressRefused,
                    format!("{label} destination address is not allowed"),
                )
                .asked_if(asked));
            }
            (result, _) => {
                attempt.report(None);
                return Ok(result);
            }
        }
    }
    Err(FetchFailure::exhausted(failed, label)
        .at(at)
        .asked_if(asked))
}

// One request, sent as it is.
pub struct RoutedRequest {
    // Names the request in its errors.
    pub label: &'static str,
    pub method: http::Method,
    pub url: reqwest::Url,
    pub headers: http::HeaderMap,
    pub body: bytes::Bytes,
    // How long the receiver has to answer once a path has connected. How long
    // a path may take to connect is the path's own.
    pub timeout: Duration,
    pub user_agent: &'static str,
}

// The head of what the receiver answered.
#[derive(Debug, Clone)]
pub struct RoutedReply {
    pub status: http::StatusCode,
    pub headers: http::HeaderMap,
}

// How much of an answer nobody reads is taken before its connection is let go.
const DISCARDED_BODY_BYTES: u64 = 64 * 1024;

// Sends `request` for `consumer` over its route. A redirect is an answer
// like another, never followed, and the answer's body is let go.
pub async fn routed_send(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    request: &RoutedRequest,
) -> Result<RoutedReply, FetchFailure> {
    let client = || {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(request.user_agent)
    };
    walk(
        runtime,
        consumer,
        request.label,
        client,
        |client, attempt| {
            let sent = client
                .request(request.method.clone(), request.url.clone())
                .headers(request.headers.clone())
                .body(request.body.clone())
                .send();
            let answered = async move {
                let response = sent
                    .await
                    .map_err(|error| FetchFailure::of_request(request.label, &error))?;
                let reply = RoutedReply {
                    status: response.status(),
                    headers: response.headers().clone(),
                };
                // The answer is its head: a body that breaks off changes nothing.
                let _ = read_bounded_body(response, DISCARDED_BODY_BYTES).await;
                Ok(reply)
            };
            async move {
                // The wait for an answer starts as a path connects, so a path
                // that never does is told by its own failure.
                let silent = async {
                    attempt.connected().await;
                    tokio::time::sleep(request.timeout).await;
                };
                tokio::select! {
                    biased;
                    answered = answered => answered,
                    () = silent => Err(FetchFailure::new(
                        FetchFailureKind::TimedOut,
                        format!("{} request timed out after its route connected", request.label),
                    )),
                }
            }
        },
    )
    .await?
}

// Sends every request of `builder` through `bridge`. reqwest hands the bridge
// the hostname, for Host and SNI; the path dials what it pinned for that
// name, or hands the name to its exit.
pub fn through_bridge(
    builder: reqwest::ClientBuilder,
    bridge: &Bridge,
) -> Result<reqwest::ClientBuilder, String> {
    bridged(builder, bridge, "socks5h")
}

fn bridged(
    builder: reqwest::ClientBuilder,
    bridge: &Bridge,
    scheme: &str,
) -> Result<reqwest::ClientBuilder, String> {
    let addr = bridge.addr().map_err(|e| e.to_string())?;
    let (user, password) = bridge.credentials();
    Ok(builder.no_proxy().proxy(
        reqwest::Proxy::all(format!("{scheme}://{addr}"))
            .map_err(|e| e.to_string())?
            .basic_auth(user, password),
    ))
}

// Pins `host` to the checked `addresses` for a client that dials it itself.
pub fn pinned(
    builder: reqwest::ClientBuilder,
    host: &str,
    port: u16,
    addresses: &[IpAddr],
) -> reqwest::ClientBuilder {
    // No addresses: the path's exit is handed the name.
    if host.parse::<IpAddr>().is_ok() || addresses.is_empty() {
        return builder;
    }
    let addresses: Vec<SocketAddr> = addresses
        .iter()
        .map(|ip| SocketAddr::new(*ip, port))
        .collect();
    builder.resolve_to_addrs(host, &addresses)
}

// The path a routed response came over, and the bridge that carries its
// body, held until the response is dropped.
#[derive(Clone)]
pub struct RoutedBody {
    path: Arc<dyn FetchPath>,
    _bridge: Arc<Bridge>,
}

impl RoutedBody {
    pub fn failed(&self) {
        self.path.body_failed();
    }
}

// Reads a whole body, refusing one larger than `limit`. A body that breaks
// off fails the read only: the path carried it.
pub async fn read_body(response: reqwest::Response, limit: u64) -> Result<Vec<u8>, String> {
    read_bounded_body(response, limit)
        .await
        .map_err(|error| error.to_string())
}

// Why a body was not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyError {
    TooLarge { limit: u64 },
    Broken,
}

impl std::fmt::Display for BodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge { limit } => write!(f, "response exceeds {limit} bytes"),
            Self::Broken => f.write_str("body read failed"),
        }
    }
}

// `read_body`, its refusal told apart.
pub async fn read_bounded_body(
    mut response: reqwest::Response,
    limit: u64,
) -> Result<Vec<u8>, BodyError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit)
    {
        return Err(BodyError::TooLarge { limit });
    }
    let route = response.extensions().get::<RoutedBody>().cloned();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| {
        // reqwest labels every frame-read failure as Decode, including a
        // truncated TCP response. Parsing happens after this complete read.
        if let Some(route) = &route {
            route.failed();
        }
        BodyError::Broken
    })? {
        let next_len = body.len().saturating_add(chunk.len());
        if next_len as u64 > limit {
            return Err(BodyError::TooLarge { limit });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

// Why a routed fetch failed, by kind, with the sentence it reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchFailure {
    pub kind: FetchFailureKind,
    pub message: String,
    pub at: FailedAt,
    // Whether the destination may have been asked, on any path: false only
    // where no request left on one.
    pub asked: bool,
}

// Whose failure a routed fetch ended for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailedAt {
    // Every path was closed, down, full or changing.
    Route,
    // A path was open, and what lies past it failed: the destination, its
    // name, or what was asked of it.
    Destination,
}

impl FailedAt {
    fn of(error: &DialError) -> Self {
        let nameless = match error {
            DialError::Egress(error) => error
                .get_ref()
                .is_some_and(|source| source.is::<NoAddress>()),
            _ => false,
        };
        if nameless || error.is_destinations() {
            Self::Destination
        } else {
            Self::Route
        }
    }

    // Of two paths' failures: one open path makes it the destination's.
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::Route, Self::Route) => Self::Route,
            (Self::Destination, _) | (_, Self::Destination) => Self::Destination,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchFailureKind {
    // The consumer's route gave no path, or no path carried the request.
    NoRoute,
    // The routes are mid-reload.
    RoutesChanging,
    // The path's resolver failed, or found no address for the host.
    Resolve,
    // The host resolves to an address fetches are refused at.
    AddressRefused,
    // The destination's certificate failed verification.
    Tls,
    // The time ran out.
    TimedOut,
    // The destination refused the connection.
    Refused,
    // A path connected, and the destination failed the request on it.
    Connection,
    // The URL is not one the fetch may use.
    Url,
    // A redirect the fetch does not follow, or one too many.
    Redirect,
}

impl FetchFailure {
    pub fn new(kind: FetchFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            at: FailedAt::Destination,
            asked: true,
        }
    }

    fn no_route(message: impl Into<String>) -> Self {
        Self {
            at: FailedAt::Route,
            asked: false,
            ..Self::new(FetchFailureKind::NoRoute, message)
        }
    }

    // The failure of a request a path carried, which its destination failed.
    pub(crate) fn of_request(label: &str, error: &reqwest::Error) -> Self {
        let kind = if weaver_nntp::tls::is_certificate_error(error) {
            FetchFailureKind::Tls
        } else if error.is_timeout() {
            FetchFailureKind::TimedOut
        } else {
            FetchFailureKind::Connection
        };
        Self::new(kind, format!("{label} request failed: {}", causes(error)))
    }

    fn at(self, at: FailedAt) -> Self {
        Self { at, ..self }
    }

    fn asked_if(self, asked: bool) -> Self {
        Self { asked, ..self }
    }

    // Whether the fetch ended for its route or its dial, with nothing sent:
    // made again, it is the first request the destination has of it. What
    // is wrong with the URL or with who answered is that however often.
    pub fn never_left(&self) -> bool {
        match self.kind {
            FetchFailureKind::NoRoute
            | FetchFailureKind::RoutesChanging
            | FetchFailureKind::Resolve
            | FetchFailureKind::TimedOut
            | FetchFailureKind::Refused => !self.asked,
            FetchFailureKind::AddressRefused
            | FetchFailureKind::Tls
            | FetchFailureKind::Connection
            | FetchFailureKind::Url
            | FetchFailureKind::Redirect => false,
        }
    }

    // The kind a failed dial or lookup of the path stands for.
    fn of_dial(error: &DialError) -> FetchFailureKind {
        match error {
            DialError::Timeout { .. } => FetchFailureKind::TimedOut,
            DialError::Refused(_) => FetchFailureKind::Refused,
            _ => FetchFailureKind::NoRoute,
        }
    }

    // No path carried the fetch; `kind` is what the last one failed of.
    fn exhausted(kind: FetchFailureKind, label: &str) -> Self {
        Self::new(
            kind,
            format!("{label} request failed on all permitted routes"),
        )
    }
}

impl From<super::RouteError> for FetchFailure {
    fn from(error: super::RouteError) -> Self {
        let kind = match error {
            super::RouteError::Changing => FetchFailureKind::RoutesChanging,
            _ => FetchFailureKind::NoRoute,
        };
        Self {
            at: FailedAt::Route,
            asked: false,
            ..Self::new(kind, error.to_string())
        }
    }
}

impl std::fmt::Display for FetchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FetchFailure {}

// Callers that report a plain string keep `?` working, with the same text.
impl From<FetchFailure> for String {
    fn from(failure: FetchFailure) -> Self {
        failure.message
    }
}

#[derive(Debug)]
pub enum AttemptError {
    // The path failed to carry the request.
    Route,
    Routed(Arc<DialError>),
    // The path's resolver failed, or found no address for the host.
    Unresolved(Arc<DialError>),
    // The request failed once it was handed to the client, before its
    // response came: the path's failure unless the attempt's dial went
    // through it. `destination` is the hop's scheme, host and port.
    Sent { destination: String, cause: String },
    // The attempt's own time ran out on a hop to `destination`, its scheme,
    // host and port: the path's unless the attempt's dial went through it,
    // as for a request that fails once handed over.
    TimedOut { destination: String },
    // The destination is refused whichever path it is reached over.
    Destination(FetchFailure),
    // The path carried a response, but the fetch cannot go on from it: a
    // redirect it does not follow.
    Answered(String),
}

// GETs `url` for `consumer` on the first of its route's paths that carries
// it, in the order the route tries them, following redirects on that path.
// `request` dresses each hop's request; it is handed the hop's URL and its
// index.
pub async fn routed_fetch<F>(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    url: &reqwest::Url,
    options: &FetchOptions,
    request: F,
) -> Result<reqwest::Response, FetchFailure>
where
    F: Fn(reqwest::RequestBuilder, &reqwest::Url, usize) -> reqwest::RequestBuilder + Sync,
{
    let label = options.label;
    let status = runtime.route(consumer, Duration::from_secs(30))?;
    let attempts = runtime
        .network
        .fetch_attempts(consumer, status)
        .map_err(FetchFailure::no_route)?;
    // What the destination failed a request of, kept for when no later
    // attempt carries the fetch.
    let mut refused = None;
    // What the latest attempt that failed to carry the fetch failed of.
    let mut failed = FetchFailureKind::NoRoute;
    // Whose failure that makes it, as in `walk`.
    let mut at = FailedAt::Route;
    // The last attempt whose path carried a request the destination failed.
    // The rest of its rung, such as the other members of a pool, would only
    // ask the same destination again from another exit.
    let mut spent: Option<Arc<FetchAttempt>> = None;
    // Whether an attempt connected, or went on from an answer to another
    // hop: either may have asked something of the destination.
    let asked = AtomicBool::new(false);
    let request = |builder: reqwest::RequestBuilder, current: &reqwest::Url, hop: usize| {
        if hop > 0 {
            asked.store(true, Ordering::Relaxed);
        }
        request(builder, current, hop)
    };
    for attempt in attempts {
        // A leg the route stopped running carries nothing more.
        if !attempt.leg_current()
            || spent
                .as_ref()
                .is_some_and(|spent| spent.same_rung(&attempt))
        {
            continue;
        }
        let path: Arc<dyn FetchPath> = attempt.clone();
        // Each attempt has the whole of the fetch's timeout: one that runs
        // out on a rung leaves the next rung its own.
        let result = tokio::select! {
            biased;
            _ = attempt.cancelled() => {
                asked.fetch_or(attempt.carried(), Ordering::Relaxed);
                continue;
            }
            result = fetch_on(&path, url, options, &request) => result,
        };
        asked.fetch_or(attempt.carried(), Ordering::Relaxed);
        let verdict = judge(
            result,
            attempt.take_transport_error(),
            attempt.carried(),
            label,
        );
        match verdict.report {
            Report::Nothing => {}
            Report::Answered => attempt.report(None),
            Report::Carried(error) => {
                attempt.request_failed();
                refused.get_or_insert(error);
                spent = Some(attempt.clone());
            }
            Report::Failed(error, kind) => {
                attempt.report(Some(&error));
                at = at.or(FailedAt::of(&error));
                failed = kind;
            }
        }
        if let Some(end) = verdict.end {
            return end.map_err(|error| FetchFailure {
                at: error.at.or(at),
                asked: asked.load(Ordering::Relaxed),
                ..error
            });
        }
    }
    let error = refused.unwrap_or_else(|| FetchFailure::exhausted(failed, label).at(at));
    Err(FetchFailure {
        asked: asked.load(Ordering::Relaxed),
        ..error
    })
}

// The address the internet sees one leg's traffic come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicAddress {
    pub address: IpAddr,
    // The proxy the answering path left through, when it left through one.
    pub proxy_id: Option<u32>,
}

// The one service a public address lookup asks, and only when the operator
// asks for a lookup: it answers with the address the request came from.
const PUBLIC_ADDRESS_URL: &str = "https://one.one.one.one/cdn-cgi/trace";
// A trace answer is a few hundred bytes.
const PUBLIC_ADDRESS_BODY_LIMIT: u64 = 4096;

// Asks the lookup service, through leg `position` of the route `consumer`
// is running, which address the leg's traffic arrives from.
pub async fn public_address(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    position: usize,
) -> Result<PublicAddress, String> {
    let url = PUBLIC_ADDRESS_URL.parse().expect("public address URL");
    let options = FetchOptions {
        label: "Public address",
        timeout: Duration::from_secs(10),
        redirects: 0,
        user_agent: "weaver/0.1",
        https_only: true,
        allow_private_network: false,
    };
    leg_public_address(runtime, consumer, position, &url, &options).await
}

// GETs `url` on leg `position` of the route `consumer` is running, and on
// no other leg, and reads the address its answer names. The leg's paths are
// tried in the order the leg tries them. The route is used as it runs, and
// no outcome is reported to it: what a lookup service does says nothing
// about the leg's own traffic.
pub async fn leg_public_address(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    position: usize,
    url: &reqwest::Url,
    options: &FetchOptions,
) -> Result<PublicAddress, String> {
    let label = options.label;
    let status = runtime.route(consumer, Duration::from_secs(30))?;
    let attempts = runtime
        .network
        .leg_fetch_attempts(consumer, position, status)?;
    let mut failure = None;
    for attempt in attempts {
        // A leg the route stopped running carries nothing more.
        if !attempt.leg_current() {
            continue;
        }
        let path: Arc<dyn FetchPath> = attempt.clone();
        let answer = async {
            let response = fetch_on(&path, url, options, &|request, _, _| request).await?;
            if !response.status().is_success() {
                return Ok(Err(format!(
                    "{label} service answered {}",
                    response.status().as_u16()
                )));
            }
            Ok(read_body(response, PUBLIC_ADDRESS_BODY_LIMIT)
                .await
                .and_then(|body| {
                    traced_address(&body).ok_or_else(|| format!("{label} service named no address"))
                }))
        };
        let result: Result<Result<IpAddr, String>, AttemptError> = tokio::select! {
            biased;
            _ = attempt.cancelled() => continue,
            result = answer => result,
        };
        let transport = attempt.take_transport_error();
        // The setups the lookup rode reached their end; nothing else hears.
        attempt.request_failed();
        match result {
            Ok(answer) => {
                return answer.map(|address| PublicAddress {
                    address,
                    proxy_id: attempt.exit_proxy(),
                });
            }
            Err(AttemptError::Destination(failure)) => return Err(failure.message),
            Err(AttemptError::Answered(message)) => return Err(message),
            Err(error) => {
                failure = Some(match (transport, error) {
                    (Some(error), _)
                    | (None, AttemptError::Routed(error) | AttemptError::Unresolved(error)) => {
                        error.to_string()
                    }
                    (None, AttemptError::TimedOut { destination }) => {
                        format!("{label} request to {destination} timed out")
                    }
                    (None, AttemptError::Sent { destination, .. }) => {
                        format!("{label} request to {destination} failed")
                    }
                    (None, _) => format!("{label} request could not be routed"),
                });
            }
        }
    }
    Err(failure.unwrap_or_else(|| format!("{label} lookup found no path on the leg")))
}

// The address a trace answer names on its `ip=` line.
fn traced_address(body: &[u8]) -> Option<IpAddr> {
    std::str::from_utf8(body)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("ip="))
        .and_then(|address| address.trim().parse().ok())
}

// What one attempt's outcome says about its path.
#[derive(Debug)]
pub enum Report {
    // Nothing: the fetch is refused whichever path carries it.
    Nothing,
    // The path carried the fetch to an answer.
    Answered,
    // The path carried a request its destination failed. The failure is the
    // fetch's when no later attempt carries it.
    Carried(FetchFailure),
    // The path failed to carry the fetch, of this kind.
    Failed(Arc<DialError>, FetchFailureKind),
}

pub struct Verdict {
    pub report: Report,
    // The fetch's result, when the outcome ends the walk.
    pub end: Option<Result<reqwest::Response, FetchFailure>>,
}

// The one owner of what an attempt's outcome means. `transport` is the
// failure of the attempt's own dial or lookup, if one failed; `carried`
// says whether its latest dial went through the path.
pub fn judge(
    result: Result<reqwest::Response, AttemptError>,
    transport: Option<Arc<DialError>>,
    carried: bool,
    label: &'static str,
) -> Verdict {
    let failed_as = |error: Arc<DialError>, kind: FetchFailureKind| Verdict {
        end: matches!(error.as_ref(), DialError::Fatal(_))
            .then(|| Err(FetchFailure::new(kind, error.to_string()).at(FailedAt::of(&error)))),
        report: Report::Failed(error, kind),
    };
    let failed = |error: Arc<DialError>| {
        let kind = FetchFailure::of_dial(&error);
        failed_as(error, kind)
    };
    if let Some(error) = transport {
        return failed(error);
    }
    match result {
        Ok(response) => Verdict {
            report: Report::Answered,
            end: Some(Ok(response)),
        },
        Err(AttemptError::Answered(message)) => Verdict {
            report: Report::Answered,
            end: Some(Err(FetchFailure::new(FetchFailureKind::Redirect, message))),
        },
        Err(AttemptError::Destination(failure)) => Verdict {
            report: Report::Nothing,
            end: Some(Err(failure)),
        },
        Err(AttemptError::Routed(error)) => failed(error),
        Err(AttemptError::Unresolved(error)) => failed_as(error, FetchFailureKind::Resolve),
        // The path carried the connection, and the destination failed the
        // request on it, as when a body breaks off: no evidence about the
        // path, so the next path is tried.
        Err(AttemptError::Sent { destination, cause }) if carried => {
            tracing::warn!(
                fetch = label,
                %destination,
                error = %cause,
                "request failed after its route connected"
            );
            Verdict {
                report: Report::Carried(FetchFailure::new(
                    FetchFailureKind::Connection,
                    format!("{label} request failed after its route connected"),
                )),
                end: None,
            }
        }
        // The path carried the connection, and the destination did not
        // answer in the attempt's time: the destination's, as above.
        Err(AttemptError::TimedOut { destination }) if carried => {
            tracing::warn!(
                fetch = label,
                %destination,
                "request timed out after its route connected"
            );
            Verdict {
                report: Report::Carried(FetchFailure::new(
                    FetchFailureKind::TimedOut,
                    format!("{label} request timed out after its route connected"),
                )),
                end: None,
            }
        }
        Err(AttemptError::Route | AttemptError::Sent { .. }) => {
            failed(Arc::new(DialError::Egress(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                format!("{label} transport or routed DNS failed"),
            ))))
        }
        // The time ran out before the attempt's dial went through: in the
        // lookup, the proxy, the tunnel or the connect.
        Err(AttemptError::TimedOut { .. }) => failed(Arc::new(DialError::Timeout {
            stage: weaver_tunnel::pipe::TimedOut::Stage(format!("{label} route")),
        })),
    }
}

const REDIRECT_STATUSES: [u16; 5] = [301, 302, 303, 307, 308];

// One attempt: every hop of the fetch on `path`, within the options'
// timeout. Each redirect is resolved and checked through the same path
// before it is followed.
pub async fn fetch_on<F>(
    path: &Arc<dyn FetchPath>,
    url: &reqwest::Url,
    options: &FetchOptions,
    request: &F,
) -> Result<reqwest::Response, AttemptError>
where
    F: Fn(reqwest::RequestBuilder, &reqwest::Url, usize) -> reqwest::RequestBuilder + Sync,
{
    // The hop under way, as scheme, host and port, for when time runs out.
    let at = std::sync::Mutex::new(scheme_host_port(url));
    tokio::time::timeout(options.timeout, hops(path, url, options, request, &at))
        .await
        .unwrap_or_else(|_| {
            Err(AttemptError::TimedOut {
                destination: std::mem::take(&mut *at.lock().expect("fetch hop")),
            })
        })
}

async fn hops<F>(
    path: &Arc<dyn FetchPath>,
    url: &reqwest::Url,
    options: &FetchOptions,
    request: &F,
    at: &std::sync::Mutex<String>,
) -> Result<reqwest::Response, AttemptError>
where
    F: Fn(reqwest::RequestBuilder, &reqwest::Url, usize) -> reqwest::RequestBuilder + Sync,
{
    let label = options.label;
    let bridge = start_bridge(path.clone()).map_err(|_| AttemptError::Route)?;
    let mut current = url.clone();
    for hop in 0..=options.redirects {
        *at.lock().expect("fetch hop") = scheme_host_port(&current);
        if options.https_only && current.scheme() != "https" {
            return Err(AttemptError::Destination(FetchFailure::new(
                FetchFailureKind::Url,
                format!("{label} URL must use https"),
            )));
        }
        let builder = reqwest::Client::builder()
            .no_proxy()
            .timeout(options.timeout)
            .user_agent(options.user_agent)
            .redirect(reqwest::redirect::Policy::none())
            .https_only(options.https_only)
            .gzip(true)
            .brotli(true)
            .deflate(true)
            .zstd(true);
        let admitted = admit(path.as_ref(), &current, options.allow_private_network)
            .await
            .map_err(|error| match error {
                AdmitError::Url(message) => {
                    AttemptError::Destination(FetchFailure::new(FetchFailureKind::Url, message))
                }
                AdmitError::Resolve(error) => AttemptError::Unresolved(Arc::new(error)),
                AdmitError::Empty => AttemptError::Unresolved(Arc::new(no_address(label))),
                AdmitError::Private => AttemptError::Destination(FetchFailure::new(
                    FetchFailureKind::AddressRefused,
                    format!("{label} destination address is not allowed"),
                )),
            })?;
        #[cfg(target_os = "android")]
        let builder = super::android_tls::configure(builder);
        let builder = through_bridge(builder, &bridge).map_err(|_| AttemptError::Route)?;
        let builder = pinned(builder, &admitted.host, admitted.port, &admitted.addresses);
        #[expect(
            clippy::disallowed_methods,
            reason = "the client rides the attempt's bridge"
        )]
        let client = builder.build().map_err(|_| AttemptError::Route)?;
        let mut response = request(client.get(current.clone()), &current, hop)
            .send()
            .await
            .map_err(|error| {
                if weaver_nntp::tls::is_certificate_error(&error) {
                    AttemptError::Destination(FetchFailure::new(
                        FetchFailureKind::Tls,
                        format!("{label} TLS verification failed"),
                    ))
                } else if error.is_timeout() {
                    // The client's timeout is the attempt's: its time ran out.
                    AttemptError::TimedOut {
                        destination: scheme_host_port(&current),
                    }
                } else {
                    AttemptError::Sent {
                        destination: scheme_host_port(&current),
                        cause: causes(&error),
                    }
                }
            })?;
        if !REDIRECT_STATUSES.contains(&response.status().as_u16()) {
            response.extensions_mut().insert(RoutedBody {
                path: path.clone(),
                _bridge: bridge,
            });
            return Ok(response);
        }
        if hop == options.redirects {
            break;
        }
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AttemptError::Answered("redirect missing Location".into()))?;
        current = current
            .join(location)
            .map_err(|e| AttemptError::Answered(format!("invalid redirect: {e}")))?;
    }
    Err(AttemptError::Answered("too many redirects".into()))
}

// `url` as scheme, host and port only: no credentials, path or query, which
// carry tracker passkeys and indexer keys.
fn scheme_host_port(url: &reqwest::Url) -> String {
    format!(
        "{}://{}:{}",
        url.scheme(),
        url.host_str().unwrap_or_default(),
        url.port_or_known_default().unwrap_or_default()
    )
}

// What a request failed of, below reqwest's own text, which names the URL.
fn causes(error: &reqwest::Error) -> String {
    let mut causes = Vec::new();
    let mut source = std::error::Error::source(error);
    while let Some(error) = source {
        causes.push(error.to_string());
        source = error.source();
    }
    causes.join(": ")
}
