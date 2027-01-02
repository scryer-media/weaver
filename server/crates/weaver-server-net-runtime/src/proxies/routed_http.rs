// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, LazyLock, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use weaver_tunnel::{
    TunnelError, TunnelProvider, TunnelStream,
    bridge::{Bridge, ConnectionOutcome},
    pipe::{DialError, Resolution},
};

use super::{BridgeFault, Consumer, FetchAttempt, Held, ProxyRuntime, RouteError};
use weaver_server_base::security::is_blocked_egress_ip;

// Why a text is no URL.
pub type UrlFault = <reqwest::Url as std::str::FromStr>::Err;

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
    // Whose route the path is of, when it knows.
    fn route(&self) -> Option<Consumer> {
        None
    }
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
    Url(UrlRefused),
    // The path's resolver failed.
    Resolve(DialError),
    // The path's resolver found no address.
    Empty,
    // The host resolves to an address private destinations are refused at.
    Private,
}

// Why a URL names no destination a fetch could go to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlRefused {
    Scheme,
    NoHost,
    Port,
    // An I2P host over https: I2P reaches it encrypted, and no authority
    // certifies an I2P name.
    HttpsOnI2p,
}

impl UrlRefused {
    // The kind of a fetch that failed of it.
    fn kind(self) -> FetchFailureKind {
        match self {
            Self::Scheme | Self::NoHost | Self::Port => FetchFailureKind::Url,
            Self::HttpsOnI2p => FetchFailureKind::HttpsOnI2p,
        }
    }
}

impl std::fmt::Display for UrlRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Scheme => "URL must use http or https",
            Self::NoHost => "URL must include a host",
            Self::Port => "invalid URL port",
            Self::HttpsOnI2p => "an I2P host is reached over http, not https",
        })
    }
}

impl std::error::Error for UrlRefused {}

pub struct Admitted {
    pub host: String,
    pub port: u16,
    // Empty when the exit proxy resolves the name.
    pub addresses: Vec<IpAddr>,
}

// The host a URL names, when a fetch may go to it.
fn admitted_host(url: &reqwest::Url) -> Result<&str, UrlRefused> {
    if !weaver_server_base::UrlScheme::of(url.scheme()).is_http() {
        return Err(UrlRefused::Scheme);
    }
    let host = url
        .host_str()
        .ok_or(UrlRefused::NoHost)?
        .trim_matches(['[', ']']);
    if https_on_i2p(url) {
        return Err(UrlRefused::HttpsOnI2p);
    }
    Ok(host)
}

/// Whether `url` names an I2P host.
pub fn names_i2p_host(url: &reqwest::Url) -> bool {
    url.host_str().is_some_and(weaver_tunnel::i2p::is_i2p_name)
}

fn https_on_i2p(url: &reqwest::Url) -> bool {
    weaver_server_base::UrlScheme::of(url.scheme()) == weaver_server_base::UrlScheme::Https
        && names_i2p_host(url)
}

/// Why an address and the route it would be asked on do not go together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum I2pAddressFault {
    /// An I2P host over https.
    HttpsOnI2p,
    /// An I2P host, on a route that does not end at an I2P proxy.
    HostOffI2p,
    /// Any other host, on a route that does.
    OtherHostOnI2p,
}

impl FetchFailureKind {
    /// The kinds that say the address and the route do not go together.
    pub fn address_fault(self) -> Option<I2pAddressFault> {
        match self {
            Self::I2pHostOffI2p => Some(I2pAddressFault::HostOffI2p),
            Self::OtherHostOnI2p => Some(I2pAddressFault::OtherHostOnI2p),
            Self::HttpsOnI2p => Some(I2pAddressFault::HttpsOnI2p),
            Self::NoRoute
            | Self::RoutesChanging
            | Self::Resolve
            | Self::AddressRefused
            | Self::Tls
            | Self::TimedOut
            | Self::Refused
            | Self::Connection
            | Self::Url
            | Self::Redirect => None,
        }
    }
}

/// Why `url` cannot be asked on a route that ends at an I2P proxy, or, when
/// not `on_i2p`, on one that does not. A fetch refuses the same ones itself.
pub fn i2p_address_fault(url: &reqwest::Url, on_i2p: bool) -> Option<I2pAddressFault> {
    if https_on_i2p(url) {
        return Some(I2pAddressFault::HttpsOnI2p);
    }
    match (names_i2p_host(url), on_i2p) {
        (true, false) => Some(I2pAddressFault::HostOffI2p),
        (false, true) => Some(I2pAddressFault::OtherHostOnI2p),
        (true, true) | (false, false) => None,
    }
}

// Resolves the URL's host the way `path` will reach it, refuses a private
// address unless allowed, and pins what it checked on the path. An address
// named in the URL is always checked, whoever resolves names.
pub async fn admit(
    path: &dyn FetchPath,
    url: &reqwest::Url,
    allow_private_network: bool,
) -> Result<Admitted, AdmitError> {
    let host = admitted_host(url).map_err(AdmitError::Url)?.to_owned();
    let port = url
        .port_or_known_default()
        .ok_or(AdmitError::Url(UrlRefused::Port))?;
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
        // The name is the exit's to resolve, so there is no address to check;
        // one that is plainly local is refused by its name.
        Resolution::Unresolved
            if !allow_private_network && weaver_torrent::network::is_local_name(host) =>
        {
            Err(AdmitError::Private)
        }
        Resolution::Unresolved => {
            let route = path.route();
            if !allow_private_network && UNCHECKED.first(route) {
                tracing::warn!(
                    route = route.map(|route| tracing::field::display(route.key())),
                    "a fetch held to public addresses is not checked on this route: its exit resolves the name"
                );
            }
            Ok(Vec::new())
        }
    }
}

// The routes told of for a name their exit resolves.
static UNCHECKED: LazyLock<ToldRoutes> = LazyLock::new(ToldRoutes::default);

// Routes a line was written for, each once in a run of the process. The
// paths that do not know their route are told of as one. Once `MOST` have
// been, no further one is: what is kept does not grow with the routes saved.
#[derive(Default)]
struct ToldRoutes(Mutex<HashSet<Option<Consumer>>>);

impl ToldRoutes {
    const MOST: usize = 256;

    // Whether `route` is told of now for the first time.
    fn first(&self, route: Option<Consumer>) -> bool {
        let mut told = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        told.len() < Self::MOST && told.insert(route)
    }
}

#[cfg(test)]
mod told_tests {
    use super::*;

    #[test]
    fn a_route_is_told_of_once() {
        let told = ToldRoutes::default();
        for route in [
            None,
            Some(Consumer::Outbound),
            Some(Consumer::Rss(1)),
            Some(Consumer::Rss(2)),
        ] {
            assert!(told.first(route), "{route:?}");
            assert!(!told.first(route), "{route:?} again");
        }
        assert!(!told.first(Some(Consumer::Outbound)));
    }

    #[test]
    fn the_routes_told_of_are_bounded() {
        let told = ToldRoutes::default();
        let most = u32::try_from(ToldRoutes::MOST).unwrap();
        let first = (0..most * 2)
            .filter(|feed| told.first(Some(Consumer::Rss(*feed))))
            .count();
        assert_eq!(first, ToldRoutes::MOST);
        assert_eq!(told.0.lock().unwrap().len(), ToldRoutes::MOST);
        // None starts over once the room is used.
        assert!(!told.first(Some(Consumer::Rss(0))));
    }
}

// A local SOCKS bridge onto `path`, up until it is dropped or revoked.
pub fn start_bridge(path: Arc<dyn FetchPath>) -> Result<Arc<Bridge>, BridgeFault> {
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
    pub fn onto(path: Arc<dyn FetchPath>) -> Result<Self, BridgeFault> {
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
) -> Result<Arc<Bridge>, BridgeFault> {
    bridge_with(&tokio::runtime::Handle::current(), provider, budget)
}

// A bridge onto `provider` whose work runs on `handle`, open to those who
// hold its credentials alone.
pub(super) fn bridge_with(
    handle: &tokio::runtime::Handle,
    provider: Arc<dyn TunnelProvider>,
    budget: Duration,
) -> Result<Arc<Bridge>, BridgeFault> {
    let mut secret = [0u8; 32];
    getrandom::fill(&mut secret).map_err(|_| BridgeFault::Credentials)?;
    Bridge::start(
        handle,
        provider,
        budget,
        ("weaver".into(), hex::encode(secret)),
    )
    .map_err(|error| BridgeFault::Start(Held::new(error)))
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

// Why a path carried nothing, where no dial or lookup of it says so.
#[derive(Debug)]
enum PathFault {
    // The bridge onto it did not start.
    BridgeDown { label: &'static str },
    // Its bridge or its client failed before a dial went through.
    NotCarried { label: &'static str },
}

impl std::fmt::Display for PathFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BridgeDown { label } => write!(f, "{label} route bridge failed"),
            Self::NotCarried { label } => write!(f, "{label} transport or routed DNS failed"),
        }
    }
}

impl std::error::Error for PathFault {}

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
            Err(AdmitError::Url(refused)) => {
                return Err(weaver_tunnel::HopFault::Above(refused.into()).engine());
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
    let attempts = runtime.network.fetch_attempts(consumer, status)?;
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
                .map_err(|error| BridgeFault::Client(Held::new(error)))?;
            Ok((bridge, client))
        });
        let Ok((_bridge, client)) = built else {
            attempt.report(Some(&DialError::Egress(std::io::Error::other(
                PathFault::BridgeDown { label },
            ))));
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
            Some(error) => {
                let kind = FetchFailure::of_lookup(&error);
                Some((error, kind))
            }
            None => attempt.take_transport_error().map(|error| {
                let kind = FetchFailure::of_dial(&error);
                (error, kind)
            }),
        };
        match (result, failure) {
            (Err(_), Some((error, kind))) => {
                attempt.report(Some(&error));
                at = at.or(FailedAt::of(&error));
                if ends_the_walk(&error) {
                    return Err(FetchFailure::new(kind, FetchCause::Dial(Held::from(error)))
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
                    FetchCause::AddressRefused { label },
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
    // The bridge is handed the host and port alone, so the URL is judged here.
    if let Err(refused) = admitted_host(&request.url) {
        return Err(FetchFailure::new(refused.kind(), FetchCause::Url(refused)).asked_if(false));
    }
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
                    .map_err(|error| FetchFailure::of_request(request.label, error))?;
                let reply = RoutedReply {
                    status: response.status(),
                    headers: response.headers().clone(),
                };
                // The answer is its head: a body that breaks off changes nothing.
                let _ = read_body(response, DISCARDED_BODY_BYTES).await;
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
                        FetchCause::Unanswered {
                            label: request.label,
                        },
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
) -> Result<reqwest::ClientBuilder, BridgeFault> {
    bridged(builder, bridge, "socks5h")
}

fn bridged(
    builder: reqwest::ClientBuilder,
    bridge: &Bridge,
    scheme: &str,
) -> Result<reqwest::ClientBuilder, BridgeFault> {
    let addr = bridge
        .addr()
        .map_err(|error| BridgeFault::Address(Held::new(error)))?;
    let (user, password) = bridge.credentials();
    Ok(builder.no_proxy().proxy(
        reqwest::Proxy::all(format!("{scheme}://{addr}"))
            .map_err(|error| BridgeFault::Client(Held::new(error)))?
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

impl std::error::Error for BodyError {}

// Reads a whole body, refusing one larger than `limit`. A body that breaks
// off fails the read only: the path carried it.
pub async fn read_body(mut response: reqwest::Response, limit: u64) -> Result<Vec<u8>, BodyError> {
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

// Why a routed fetch failed: its kind, and the cause it reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchFailure {
    pub kind: FetchFailureKind,
    pub cause: FetchCause,
    pub at: FailedAt,
    // Whether the destination may have been asked, on any path: false only
    // where no request left on one.
    pub asked: bool,
}

// What a routed fetch failed of, one variant per cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchCause {
    // The consumer's route gave no path to try.
    Route(RouteError),
    // A dial or lookup no other path can better.
    Dial(Held<DialError>),
    AddressRefused {
        label: &'static str,
    },
    NotHttps {
        label: &'static str,
    },
    Url(UrlRefused),
    Redirect(RedirectFault),
    // The destination's certificate failed verification.
    TlsRefused {
        label: &'static str,
    },
    Request {
        label: &'static str,
        fault: RequestFault,
    },
    // A path connected, and the request on it was cut.
    Cut {
        label: &'static str,
    },
    // A path connected, and no answer came in time.
    Unanswered {
        label: &'static str,
    },
    // No path carried the fetch.
    Exhausted {
        label: &'static str,
    },
}

impl std::fmt::Display for FetchCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Route(error) => write!(f, "{error}"),
            Self::Dial(error) => write!(f, "{error}"),
            Self::AddressRefused { label } => {
                write!(f, "{label} destination address is not allowed")
            }
            Self::NotHttps { label } => write!(f, "{label} URL must use https"),
            Self::Url(refused) => write!(f, "{refused}"),
            Self::Redirect(fault) => write!(f, "{fault}"),
            Self::TlsRefused { label } => write!(f, "{label} TLS verification failed"),
            Self::Request { label, fault } => write!(f, "{label} request failed: {fault}"),
            Self::Cut { label } => {
                write!(f, "{label} request failed after its route connected")
            }
            Self::Unanswered { label } => {
                write!(f, "{label} request timed out after its route connected")
            }
            Self::Exhausted { label } => {
                write!(f, "{label} request failed on all permitted routes")
            }
        }
    }
}

// What a request handed to the client failed of. It says the causes below
// the client's own text, which names the URL, and so never the URL.
#[derive(Clone)]
pub struct RequestFault(Arc<dyn std::error::Error + Send + Sync>);

impl RequestFault {
    pub fn new(error: reqwest::Error) -> Self {
        Self(Arc::new(error.without_url()))
    }
    // A failure below which nothing says more.
    #[cfg(any(test, feature = "test-support"))]
    pub fn unsaid() -> Self {
        Self(Arc::new(UrlRefused::NoHost))
    }
}

impl std::fmt::Display for RequestFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut source = self.0.source();
        let mut first = true;
        while let Some(error) = source {
            if !first {
                f.write_str(": ")?;
            }
            write!(f, "{error}")?;
            first = false;
            source = error.source();
        }
        Ok(())
    }
}

impl std::fmt::Debug for RequestFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

// Two faults are the same when they say the same.
impl PartialEq for RequestFault {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl Eq for RequestFault {}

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
    // An I2P host, asked for or sent on to, on a route that does not end at
    // an I2P proxy.
    I2pHostOffI2p,
    // Any other host, asked for or sent on to, on a route that does.
    OtherHostOnI2p,
    // An I2P host over https.
    HttpsOnI2p,
}

impl FetchFailure {
    pub fn new(kind: FetchFailureKind, cause: FetchCause) -> Self {
        Self {
            kind,
            cause,
            at: FailedAt::Destination,
            asked: true,
        }
    }

    // The failure of a request a path carried, which its destination failed.
    pub(crate) fn of_request(label: &'static str, error: reqwest::Error) -> Self {
        let kind = if weaver_nntp::tls::is_certificate_error(&error) {
            FetchFailureKind::Tls
        } else if error.is_timeout() {
            FetchFailureKind::TimedOut
        } else {
            FetchFailureKind::Connection
        };
        let fault = RequestFault::new(error);
        Self::new(kind, FetchCause::Request { label, fault })
    }

    fn at(self, at: FailedAt) -> Self {
        Self { at, ..self }
    }

    fn asked_if(self, asked: bool) -> Self {
        Self { asked, ..self }
    }

    // Whether it was asked for, or sent on to, an address that is neither
    // http nor https.
    pub fn of_other_scheme(&self) -> bool {
        self.cause == FetchCause::Url(UrlRefused::Scheme)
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
            | FetchFailureKind::Refused
            | FetchFailureKind::I2pHostOffI2p
            | FetchFailureKind::OtherHostOnI2p => !self.asked,
            FetchFailureKind::AddressRefused
            | FetchFailureKind::Tls
            | FetchFailureKind::Connection
            | FetchFailureKind::Url
            | FetchFailureKind::Redirect
            | FetchFailureKind::HttpsOnI2p => false,
        }
    }

    // The kind a failed lookup of the path stands for: the name's, unless
    // the path takes no such name.
    fn of_lookup(error: &DialError) -> FetchFailureKind {
        match Self::of_dial(error) {
            kind @ (FetchFailureKind::I2pHostOffI2p | FetchFailureKind::OtherHostOnI2p) => kind,
            FetchFailureKind::NoRoute
            | FetchFailureKind::RoutesChanging
            | FetchFailureKind::Resolve
            | FetchFailureKind::AddressRefused
            | FetchFailureKind::Tls
            | FetchFailureKind::TimedOut
            | FetchFailureKind::Refused
            | FetchFailureKind::Connection
            | FetchFailureKind::Url
            | FetchFailureKind::Redirect
            | FetchFailureKind::HttpsOnI2p => FetchFailureKind::Resolve,
        }
    }

    // The kind a failed dial of the path stands for.
    fn of_dial(error: &DialError) -> FetchFailureKind {
        match error {
            DialError::Timeout { .. } => FetchFailureKind::TimedOut,
            DialError::Refused(_) => FetchFailureKind::Refused,
            DialError::I2pNameOffI2p { .. } => FetchFailureKind::I2pHostOffI2p,
            DialError::NotAnI2pName { .. } => FetchFailureKind::OtherHostOnI2p,
            DialError::Skipped(_)
            | DialError::AtCapacity(_)
            | DialError::SessionBudget
            | DialError::Bind(_)
            | DialError::Egress(_)
            | DialError::Hop { .. }
            | DialError::Destination(_)
            | DialError::I2p(_)
            | DialError::Fatal(_) => FetchFailureKind::NoRoute,
        }
    }

    // No path carried the fetch; `kind` is what the last one failed of.
    fn exhausted(kind: FetchFailureKind, label: &'static str) -> Self {
        Self::new(kind, FetchCause::Exhausted { label })
    }
}

impl From<RouteError> for FetchFailure {
    fn from(error: RouteError) -> Self {
        let kind = match error {
            RouteError::Changing => FetchFailureKind::RoutesChanging,
            RouteError::Refused(_)
            | RouteError::Missing(_)
            | RouteError::ConsumerGone
            | RouteError::Invalid(_)
            | RouteError::Stopped
            | RouteError::Full
            | RouteError::Allocation(_)
            | RouteError::LegDown(_)
            | RouteError::MemberUnusable { .. }
            | RouteError::NoFetches(_)
            | RouteError::Fault(_) => FetchFailureKind::NoRoute,
        };
        Self {
            at: FailedAt::Route,
            asked: false,
            ..Self::new(kind, FetchCause::Route(error))
        }
    }
}

impl std::fmt::Display for FetchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.cause, f)
    }
}

impl std::error::Error for FetchFailure {}

// Callers that report a plain string keep `?` working, with the same text.
impl From<FetchFailure> for String {
    fn from(failure: FetchFailure) -> Self {
        failure.to_string()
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
    Sent {
        destination: String,
        cause: RequestFault,
    },
    // The attempt's own time ran out on a hop to `destination`, its scheme,
    // host and port: the path's unless the attempt's dial went through it,
    // as for a request that fails once handed over.
    TimedOut {
        destination: String,
    },
    // The destination is refused whichever path it is reached over.
    Destination(FetchFailure),
    // The path carried a response, but the fetch cannot go on from it: a
    // redirect it does not follow.
    Answered(RedirectFault),
}

// Why a redirect is not followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedirectFault {
    NoLocation,
    Invalid(UrlFault),
    TooMany,
}

impl std::fmt::Display for RedirectFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoLocation => f.write_str("redirect missing Location"),
            Self::Invalid(error) => write!(f, "invalid redirect: {error}"),
            Self::TooMany => f.write_str("too many redirects"),
        }
    }
}

impl std::error::Error for RedirectFault {}

// What the first hop of a fetch is asked with. Any later hop is a GET with
// none of it: a redirected address is sent no header or body of the caller's.
#[derive(Clone)]
pub struct FirstRequest {
    pub method: http::Method,
    pub headers: http::HeaderMap,
    pub body: Option<bytes::Bytes>,
}

impl FirstRequest {
    fn builder(&self, client: &reqwest::Client, url: reqwest::Url) -> reqwest::RequestBuilder {
        let builder = client
            .request(self.method.clone(), url)
            .headers(self.headers.clone());
        match &self.body {
            Some(body) => builder.body(body.clone()),
            None => builder,
        }
    }
}

// Asks `url` as `first` says for `consumer`, on the path, within the bounds
// and past the redirects a [`routed_fetch`] of it would go. An attempt that
// fails on one path is made again on the next, whatever its method.
pub async fn routed_request(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    url: &reqwest::Url,
    options: &FetchOptions,
    first: &FirstRequest,
) -> Result<reqwest::Response, FetchFailure> {
    let as_built = |request, _: &reqwest::Url, _| request;
    fetch_asked(runtime, consumer, url, options, Some(first), as_built).await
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
    fetch_asked(runtime, consumer, url, options, None, request).await
}

async fn fetch_asked<F>(
    runtime: &ProxyRuntime,
    consumer: Consumer,
    url: &reqwest::Url,
    options: &FetchOptions,
    first: Option<&FirstRequest>,
    request: F,
) -> Result<reqwest::Response, FetchFailure>
where
    F: Fn(reqwest::RequestBuilder, &reqwest::Url, usize) -> reqwest::RequestBuilder + Sync,
{
    let label = options.label;
    let status = runtime.route(consumer, Duration::from_secs(30))?;
    let attempts = runtime.network.fetch_attempts(consumer, status)?;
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
            result = attempt_on(&path, url, options, first, &request, &asked) => result,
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

// Why a leg's public address is not known.
#[derive(Debug, Clone)]
pub enum PublicAddressFault {
    // The leg has no path to ask over.
    Route(RouteError),
    // Every path of the leg went before it was asked over.
    NoPath {
        label: &'static str,
    },
    Destination(FetchFailure),
    Redirect(RedirectFault),
    Dial(Arc<DialError>),
    // The hop to `destination`, its scheme, host and port.
    TimedOut {
        label: &'static str,
        destination: String,
    },
    Cut {
        label: &'static str,
        destination: String,
    },
    NotCarried {
        label: &'static str,
    },
    Status {
        label: &'static str,
        status: http::StatusCode,
    },
    Body(BodyError),
    NoAddress {
        label: &'static str,
    },
}

impl std::fmt::Display for PublicAddressFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Route(error) => write!(f, "{error}"),
            Self::NoPath { label } => write!(f, "{label} lookup found no path on the leg"),
            Self::Destination(failure) => write!(f, "{failure}"),
            Self::Redirect(fault) => write!(f, "{fault}"),
            Self::Dial(error) => write!(f, "{error}"),
            Self::TimedOut { label, destination } => {
                write!(f, "{label} request to {destination} timed out")
            }
            Self::Cut { label, destination } => {
                write!(f, "{label} request to {destination} failed")
            }
            Self::NotCarried { label } => write!(f, "{label} request could not be routed"),
            Self::Status { label, status } => {
                write!(f, "{label} service answered {}", status.as_u16())
            }
            Self::Body(error) => write!(f, "{error}"),
            Self::NoAddress { label } => write!(f, "{label} service named no address"),
        }
    }
}

impl std::error::Error for PublicAddressFault {}

impl From<RouteError> for PublicAddressFault {
    fn from(error: RouteError) -> Self {
        Self::Route(error)
    }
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
) -> Result<PublicAddress, PublicAddressFault> {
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
) -> Result<PublicAddress, PublicAddressFault> {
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
                return Ok(Err(PublicAddressFault::Status {
                    label,
                    status: response.status(),
                }));
            }
            Ok(read_body(response, PUBLIC_ADDRESS_BODY_LIMIT)
                .await
                .map_err(PublicAddressFault::Body)
                .and_then(|body| {
                    traced_address(&body).ok_or(PublicAddressFault::NoAddress { label })
                }))
        };
        let result: Result<Result<IpAddr, PublicAddressFault>, AttemptError> = tokio::select! {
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
            Err(AttemptError::Destination(failure)) => {
                return Err(PublicAddressFault::Destination(failure));
            }
            Err(AttemptError::Answered(fault)) => return Err(PublicAddressFault::Redirect(fault)),
            Err(error) => {
                failure = Some(match (transport, error) {
                    (Some(error), _)
                    | (None, AttemptError::Routed(error) | AttemptError::Unresolved(error)) => {
                        PublicAddressFault::Dial(error)
                    }
                    (None, AttemptError::TimedOut { destination }) => {
                        PublicAddressFault::TimedOut { label, destination }
                    }
                    (None, AttemptError::Sent { destination, .. }) => {
                        PublicAddressFault::Cut { label, destination }
                    }
                    (None, AttemptError::Route) => PublicAddressFault::NotCarried { label },
                    (None, AttemptError::Destination(failure)) => {
                        PublicAddressFault::Destination(failure)
                    }
                    (None, AttemptError::Answered(fault)) => PublicAddressFault::Redirect(fault),
                });
            }
        }
    }
    Err(failure.unwrap_or(PublicAddressFault::NoPath { label }))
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

// Whether no other path of the route can better `error`. A route's paths all
// end at an I2P proxy or none does, so a host one refuses for that is refused
// by each.
fn ends_the_walk(error: &DialError) -> bool {
    matches!(
        error,
        DialError::Fatal(_) | DialError::I2pNameOffI2p { .. } | DialError::NotAnI2pName { .. }
    )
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
        end: ends_the_walk(&error).then(|| {
            let cause = FetchCause::Dial(Held::from(error.clone()));
            Err(FetchFailure::new(kind, cause).at(FailedAt::of(&error)))
        }),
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
        Err(AttemptError::Answered(fault)) => Verdict {
            report: Report::Answered,
            end: Some(Err(FetchFailure::new(
                FetchFailureKind::Redirect,
                FetchCause::Redirect(fault),
            ))),
        },
        Err(AttemptError::Destination(failure)) => Verdict {
            report: Report::Nothing,
            end: Some(Err(failure)),
        },
        Err(AttemptError::Routed(error)) => failed(error),
        Err(AttemptError::Unresolved(error)) => {
            let kind = FetchFailure::of_lookup(&error);
            failed_as(error, kind)
        }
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
                    FetchCause::Cut { label },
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
                    FetchCause::Unanswered { label },
                )),
                end: None,
            }
        }
        Err(AttemptError::Route | AttemptError::Sent { .. }) => {
            failed(Arc::new(DialError::Egress(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                PathFault::NotCarried { label },
            ))))
        }
        // The time ran out before the attempt's dial went through: in the
        // lookup, the proxy, the tunnel or the connect.
        Err(AttemptError::TimedOut { .. }) => failed(Arc::new(DialError::Timeout {
            stage: weaver_tunnel::pipe::TimedOut::Fetch { label },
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
    attempt_on(path, url, options, None, request, &AtomicBool::new(false)).await
}

// `asked` is set once an answer leads to another hop, however that hop ends.
async fn attempt_on<F>(
    path: &Arc<dyn FetchPath>,
    url: &reqwest::Url,
    options: &FetchOptions,
    first: Option<&FirstRequest>,
    request: &F,
    asked: &AtomicBool,
) -> Result<reqwest::Response, AttemptError>
where
    F: Fn(reqwest::RequestBuilder, &reqwest::Url, usize) -> reqwest::RequestBuilder + Sync,
{
    // The hop under way, as scheme, host and port, for when time runs out.
    let at = std::sync::Mutex::new(scheme_host_port(url));
    tokio::time::timeout(
        options.timeout,
        hops(path, url, options, first, request, asked, &at),
    )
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
    first: Option<&FirstRequest>,
    request: &F,
    went_on: &AtomicBool,
    at: &std::sync::Mutex<String>,
) -> Result<reqwest::Response, AttemptError>
where
    F: Fn(reqwest::RequestBuilder, &reqwest::Url, usize) -> reqwest::RequestBuilder + Sync,
{
    let label = options.label;
    let bridge = start_bridge(path.clone()).map_err(|_| AttemptError::Route)?;
    let mut current = url.clone();
    for hop in 0..=options.redirects {
        if hop > 0 {
            went_on.store(true, Ordering::Relaxed);
        }
        *at.lock().expect("fetch hop") = scheme_host_port(&current);
        if options.https_only
            && weaver_server_base::UrlScheme::of(current.scheme())
                != weaver_server_base::UrlScheme::Https
        {
            return Err(AttemptError::Destination(FetchFailure::new(
                FetchFailureKind::Url,
                FetchCause::NotHttps { label },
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
                AdmitError::Url(refused) => AttemptError::Destination(FetchFailure::new(
                    refused.kind(),
                    FetchCause::Url(refused),
                )),
                AdmitError::Resolve(error) => AttemptError::Unresolved(Arc::new(error)),
                AdmitError::Empty => AttemptError::Unresolved(Arc::new(no_address(label))),
                AdmitError::Private => AttemptError::Destination(FetchFailure::new(
                    FetchFailureKind::AddressRefused,
                    FetchCause::AddressRefused { label },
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
        let asked = match first {
            Some(first) if hop == 0 => first.builder(&client, current.clone()),
            Some(_) | None => client.get(current.clone()),
        };
        let mut response = request(asked, &current, hop)
            .send()
            .await
            .map_err(|error| {
                if weaver_nntp::tls::is_certificate_error(&error) {
                    AttemptError::Destination(FetchFailure::new(
                        FetchFailureKind::Tls,
                        FetchCause::TlsRefused { label },
                    ))
                } else if error.is_timeout() {
                    // The client's timeout is the attempt's: its time ran out.
                    AttemptError::TimedOut {
                        destination: scheme_host_port(&current),
                    }
                } else {
                    AttemptError::Sent {
                        destination: scheme_host_port(&current),
                        cause: RequestFault::new(error),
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
            .ok_or(AttemptError::Answered(RedirectFault::NoLocation))?;
        current = current
            .join(location)
            .map_err(|error| AttemptError::Answered(RedirectFault::Invalid(error)))?;
    }
    Err(AttemptError::Answered(RedirectFault::TooMany))
}

// `url` as scheme, host and port only: no credentials, path or query, which
// carry tracker passkeys and API keys.
fn scheme_host_port(url: &reqwest::Url) -> String {
    format!(
        "{}://{}:{}",
        url.scheme(),
        url.host_str().unwrap_or_default(),
        url.port_or_known_default().unwrap_or_default()
    )
}
