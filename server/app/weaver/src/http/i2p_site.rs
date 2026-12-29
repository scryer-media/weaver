// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// I2P sites shown in a frame of the web, at `/i2p/site/{pass}/{host}/…`.
//
// The frame is sandboxed with an origin of its own, so it sends no session
// cookie and a pass in its address stands for the session that asked for it.
// A site is reached as the browser proxy reaches it. Its pages are rewritten
// to load and link through here alone, which the policy they are answered
// with holds them to as well.

mod address;
mod cookies;
mod page;
mod style;

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, HttpBody};
use axum::extract::{ConnectInfo, Extension, Request};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use chrono::Utc;
use graphql_turbo::futures_util::stream;
use tower_http::limit::RequestBodyLimitLayer;
use weaver_server_api::proxies::{I2pSitePasses, PassHolder};
use weaver_server_core::SchedulerHandle;
use weaver_server_core::proxies::browsing_proxy::{Reach, Refusal, SiteBody, site_host};

use super::RequestAuthContext;
use super::assets::BaseUrl;
use super::auth::{BrowserSessionPolicy, LoginRateLimiter, login_client_id, resolve_caller};
use address::{Address, LEAVE, Use};
use cookies::Jar;
use page::Page;
use style::Style;

// Where every address of a framed site is, beneath the base URL.
pub(super) const SITES: &str = "/i2p/site/";
// The most a page sends to its site: a form, or a file it uploads.
const REQUEST_BODY_LIMIT_BYTES: usize = 8 * 1024 * 1024;
// How long the head of a site's answer is waited for: its stream, the
// request, and what the site takes.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(150);

const REFRESH: HeaderName = HeaderName::from_static("refresh");

// What of a browser's request goes to a site. The rest tells it of the
// browser, of Weaver or of what is in front of Weaver.
const ASKED: [HeaderName; 5] = [
    header::ACCEPT,
    header::ACCEPT_LANGUAGE,
    header::CONTENT_TYPE,
    header::CONTENT_LENGTH,
    header::RANGE,
];
// What of a site's answer goes to the browser as it is. A policy, a cookie or
// a login of the site's own does not.
const ANSWERED: [HeaderName; 6] = [
    header::CONTENT_TYPE,
    header::CONTENT_DISPOSITION,
    header::CONTENT_LANGUAGE,
    header::LAST_MODIFIED,
    header::RETRY_AFTER,
    header::ALLOW,
];
// And with these, where its body is passed on as it is too.
const FRAMED: [HeaderName; 4] = [
    header::CONTENT_LENGTH,
    header::CONTENT_ENCODING,
    header::CONTENT_RANGE,
    header::ACCEPT_RANGES,
];

// What the sites shown share.
#[derive(Clone)]
pub(super) struct I2pSites(Arc<Shared>);

struct Shared {
    reach: Box<dyn Fn() -> Option<Reach> + Send + Sync>,
    cookies: Jar,
    // Wrong passes, counted apart from failed logins.
    failures: LoginRateLimiter,
}

impl I2pSites {
    pub(super) fn new(reach: impl Fn() -> Option<Reach> + Send + Sync + 'static) -> Self {
        Self(Arc::new(Shared {
            reach: Box::new(reach),
            cookies: Jar::default(),
            failures: LoginRateLimiter::default(),
        }))
    }

    // The way browsing takes now, on whatever route it has by then.
    pub(super) fn of(handle: SchedulerHandle) -> Self {
        Self::new(move || Some(handle.proxy_runtime()?.network.i2p_browsing_reach()))
    }
}

pub(super) fn routes(sites: I2pSites) -> Router {
    let site = || get(site_handler).post(site_handler);
    Router::new()
        .route("/i2p/site/{pass}/{host}/", site())
        .route("/i2p/site/{pass}/{host}/{*path}", site())
        .route_layer(RequestBodyLimitLayer::new(REQUEST_BODY_LIMIT_BYTES))
        .layer(Extension(sites))
}

// The parts of a framed site's address, none of them decoded: the pass, the
// host, and the path with its first slash.
fn parts(path: &str) -> Option<(&str, &str, &str)> {
    let (pass, rest) = path.strip_prefix(SITES)?.split_once('/')?;
    let (host, _) = rest.split_once('/')?;
    Some((pass, host, rest.get(host.len()..)?))
}

// The one answer to a pass that is wrong, ended or another site's, and to a
// host that is none.
fn refused() -> Response {
    StatusCode::NOT_FOUND.into_response()
}

async fn site_handler(
    Extension(I2pSites(shared)): Extension<I2pSites>,
    Extension(auth): Extension<RequestAuthContext>,
    Extension(passes): Extension<I2pSitePasses>,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    request: Request,
) -> Response {
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    let client = login_client_id(&auth.security, request.headers(), peer);
    if shared.failures.too_many_from(&client) {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }
    let uri = request.uri().clone();
    let given = parts(uri.path())
        .filter(|(_, host, _)| site_host(host).as_deref() == Some(*host))
        .and_then(|(pass, host, path)| Some((pass, host, path, passes.holder(pass, host)?)));
    let Some((pass, host, path, holder)) = given else {
        shared.failures.record_failure_from(&client);
        return refused();
    };
    if !signed_in(&auth, &holder).await {
        passes.end(pass);
        return refused();
    }
    shared.failures.record_success_from(&client);
    if let Err(status) = super::i2p_browsing::browsing_on(&auth.db).await {
        return status.into_response();
    }

    let target = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.to_owned(),
    };
    let Some(address) = Address::new(&base_url, pass, host, &target) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(policy) = policy(request.headers(), &address) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut response = match target
        .strip_prefix('/')
        .and_then(|to| to.strip_prefix(LEAVE))
    {
        Some(to) => leave(to),
        None => shared
            .ask(&address, host, path, &target, request)
            .await
            .unwrap_or_else(refusal),
    };
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_SECURITY_POLICY, policy);
    for (name, value) in [
        (header::X_FRAME_OPTIONS, "SAMEORIGIN"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CACHE_CONTROL, "no-store"),
        // The page's own requests come from an origin of no name.
        (header::ACCESS_CONTROL_ALLOW_ORIGIN, "null"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    response
}

// Whether the session a pass was given to is still the one it was.
async fn signed_in(auth: &RequestAuthContext, holder: &PassHolder) -> bool {
    resolve_caller(
        &auth.db,
        &auth.auth_cache,
        &auth.api_key_cache,
        auth.session_token.0.as_str(),
        &auth.security,
        BrowserSessionPolicy::TrustedPeer(holder.evidence.peer),
        &holder.evidence.headers,
    )
    .await
    .is_ok_and(|caller| caller.identity == holder.identity && caller.scope == holder.scope)
}

// What holds a page to its own site through Weaver, whatever its scripts do.
// A policy names a host, so it is the one this was asked on; one of `http`
// covers `https` too.
fn policy(headers: &HeaderMap, address: &Address) -> Option<HeaderValue> {
    let asked = super::routes::host_header_authority(headers).ok()??;
    let mut here = super::i2p_browsing::plain_host(asked.host())?;
    if let Some(port) = asked.port() {
        here = format!("{here}:{port}");
    }
    let site = format!("http://{here}{}/", address.root());
    HeaderValue::from_str(&format!(
        "sandbox allow-scripts allow-forms allow-downloads; \
         default-src {site} 'unsafe-inline' 'unsafe-eval' data: blob:; \
         form-action {site}; frame-ancestors 'self'; base-uri 'none'"
    ))
    .ok()
}

fn refusal(refusal: Refusal) -> Response {
    (refusal.status(), refusal.text()).into_response()
}

// The page that asks the web to show another site. `to` is what follows
// [`LEAVE`]: that site's host and path.
fn leave(to: &str) -> Response {
    let to = to.strip_prefix('/').unwrap_or_default();
    let (host, path) = to.split_at(to.find('/').unwrap_or(to.len()));
    let Some(host) = site_host(host) else {
        return refused();
    };
    let path = if path.is_empty() { "/" } else { path };
    let Ok(message) = weaver_json::to_string(&weaver_json::json!({"host": host, "path": path}))
    else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    // It is written into a script, which a tag in it would end.
    let message = message.replace('<', "\\u003c");
    axum::response::Html(format!(
        "<!doctype html><meta charset=\"utf-8\">\
         <script>window.parent.postMessage({message}, \"*\")</script>"
    ))
    .into_response()
}

impl Shared {
    async fn ask(
        &self,
        address: &Address,
        host: &str,
        path: &str,
        target: &str,
        request: Request,
    ) -> Result<Response, Refusal> {
        let reach = (self.reach)().ok_or(Refusal::RouteDown)?;
        let (given, body) = request.into_parts();
        let mut asked = Request::new(body);
        *asked.uri_mut() = Uri::try_from(format!("{}{target}", address.origin()))
            .map_err(|_| Refusal::Malformed)?;
        let headers = asked.headers_mut();
        for name in ASKED {
            if let Some(value) = given.headers.get(&name) {
                headers.insert(name, value.clone());
            }
        }
        // The body is rewritten as it comes, so it comes as it is.
        headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_static("identity"),
        );
        if let Some(cookies) = self.cookies.of(host, path, Utc::now()) {
            headers.insert(header::COOKIE, cookies);
        }
        // Many a site takes a form from its own pages alone.
        if given.method == Method::POST {
            let origin = address.origin();
            for (name, value) in [
                (header::REFERER, format!("{origin}/")),
                (header::ORIGIN, origin),
            ] {
                let value = HeaderValue::from_str(&value).map_err(|_| Refusal::Malformed)?;
                headers.insert(name, value);
            }
        }
        *asked.method_mut() = given.method;

        let answer = tokio::time::timeout(ANSWER_TIMEOUT, reach.fetch(asked))
            .await
            .map_err(|_| Refusal::TimedOut)??;
        let (answer, body) = answer.into_parts();
        self.cookies.keep(
            host,
            path,
            answer.headers.get_all(header::SET_COOKIE).iter(),
            Utc::now(),
        );
        shown(address, answer.status, &answer.headers, body)
    }
}

// What a site answers with, as far as it is told from the rest here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Page,
    Style,
    Torrent,
    Other,
}

impl Kind {
    fn of(content_type: &str) -> Self {
        let kind = content_type.split(';').next().unwrap_or_default().trim();
        let is = |name: &str| kind.eq_ignore_ascii_case(name);
        if is("text/html") || is("application/xhtml+xml") {
            Self::Page
        } else if is("text/css") {
            Self::Style
        } else if is("application/x-bittorrent") {
            Self::Torrent
        } else {
            Self::Other
        }
    }
}

fn charset(content_type: &str) -> Option<&str> {
    content_type.split(';').skip(1).find_map(|part| {
        let (name, value) = part.split_once('=')?;
        name.trim()
            .eq_ignore_ascii_case("charset")
            .then(|| value.trim().trim_matches('"'))
    })
}

fn shown(
    address: &Address,
    status: StatusCode,
    site: &HeaderMap,
    body: SiteBody,
) -> Result<Response, Refusal> {
    let text = |name: HeaderName| site.get(name).and_then(|value| value.to_str().ok());
    let content_type = text(header::CONTENT_TYPE).unwrap_or_default();
    let kind = Kind::of(content_type);
    let rewriting = match kind {
        Kind::Page => {
            let page = Page::new(address, charset(content_type));
            Some(Rewriter::Page(page.ok_or(Refusal::BadAnswer)?))
        }
        Kind::Style => Some(Rewriter::Style(address.clone(), Style::new())),
        Kind::Torrent | Kind::Other => None,
    };
    // It was asked for as it is, and nothing else can be rewritten.
    let encoded = text(header::CONTENT_ENCODING)
        .is_some_and(|coding| !coding.trim().eq_ignore_ascii_case("identity"));
    if rewriting.is_some() && encoded {
        return Err(Refusal::BadAnswer);
    }

    let mut headers = HeaderMap::new();
    let passed = if rewriting.is_none() {
        &FRAMED[..]
    } else {
        &[]
    };
    for name in ANSWERED.iter().chain(passed) {
        if let Some(value) = site.get(name) {
            headers.insert(name.clone(), value.clone());
        }
    }
    if let Some(to) = text(header::LOCATION) {
        let to = address.map(to, Use::Go);
        // One to the page itself, or that carries what it names, is dropped.
        if let Some(to) = to.and_then(|to| HeaderValue::try_from(to).ok()) {
            headers.insert(header::LOCATION, to);
        }
    }
    if let Some(to) = text(REFRESH)
        && let Ok(to) = HeaderValue::try_from(address.refresh(to))
    {
        headers.insert(REFRESH, to);
    }
    if kind == Kind::Torrent {
        let attached = text(header::CONTENT_DISPOSITION).is_some_and(|given| {
            given
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("attachment")
        });
        if !attached {
            headers.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment"),
            );
        }
    }

    let mut response = Response::new(match rewriting {
        Some(rewriter) => rewritten(body, rewriter),
        None => Body::new(body),
    });
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok(response)
}

enum Rewriter {
    Page(Page),
    Style(Address, Style),
}

// The rest of an answer cannot be rewritten, so it breaks off.
#[derive(Debug)]
struct Unreadable;

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the I2P site's answer could not be read")
    }
}

impl std::error::Error for Unreadable {}

impl Rewriter {
    fn push(&mut self, chunk: &[u8]) -> Result<Vec<u8>, Unreadable> {
        match self {
            Self::Page(page) => page.push(chunk).map_err(|_| Unreadable),
            Self::Style(address, style) => sheet(address, style, chunk, false),
        }
    }

    fn end(self) -> Result<Vec<u8>, Unreadable> {
        match self {
            Self::Page(page) => page.end().map_err(|_| Unreadable),
            Self::Style(address, mut style) => sheet(&address, &mut style, &[], true),
        }
    }
}

fn sheet(
    address: &Address,
    style: &mut Style,
    chunk: &[u8],
    last: bool,
) -> Result<Vec<u8>, Unreadable> {
    let mut out = Vec::with_capacity(chunk.len());
    style
        .push(address, chunk, last, &mut out)
        .map_err(|_| Unreadable)?;
    Ok(out)
}

fn rewritten(body: SiteBody, rewriter: Rewriter) -> Body {
    Body::from_stream(stream::try_unfold(
        Some((body, rewriter)),
        |state| async move {
            let Some((mut body, mut rewriter)) = state else {
                return Ok(None);
            };
            loop {
                let next = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
                let (out, state) = match next {
                    None => (rewriter.end()?, None),
                    Some(Err(_)) => return Err(Unreadable),
                    Some(Ok(frame)) => {
                        let Ok(chunk) = frame.into_data() else {
                            continue;
                        };
                        (rewriter.push(&chunk)?, Some((body, rewriter)))
                    }
                };
                // Nothing is passed on until there is some of it.
                match (out.is_empty(), state) {
                    (true, Some(state)) => (body, rewriter) = state,
                    (true, None) => return Ok(None),
                    (false, state) => return Ok(Some((Bytes::from(out), state))),
                }
            }
        },
    ))
}

#[cfg(test)]
#[path = "i2p_site/tests.rs"]
mod tests;
