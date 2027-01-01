// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// I2P sites shown in a frame of the web, at `/i2p/site/{pass}/{host}/…`.
//
// The frame is sandboxed with an origin of its own, so it sends no session
// cookie and a pass in its address stands for the session that asked for it.
// A site is reached as the browser proxy reaches it. Its pages are rewritten
// to load and link through here alone, which the policy they are answered
// with holds them to as well.
//
// A torrent file or a magnet link that a page leads to is held for the
// session, which is asked whether to add it. Nothing here adds one: a site's
// scripts can ask for whatever a click can.
//
// The pages a frame was last given are kept with its pass as they were sent,
// and shown again where the web says that it goes back or forward to one.
//
// The icon of a page shown is saved for its host, and served to whoever may
// read at `/i2p/icon/{host}` without asking the site.

mod address;
mod caching;
mod coding;
mod colors;
mod cookies;
mod icons;
mod library;
mod page;
mod recolor;
mod style;

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, HttpBody};
use axum::extract::{ConnectInfo, Extension, Request};
use axum::http::response::Parts;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use graphql_turbo::futures_util::stream;
use jiff::Timestamp;
use serde::Serialize;
use tokio::sync::Semaphore;
use tower_http::limit::RequestBodyLimitLayer;
use weaver_server_api::proxies::{
    I2pSitePasses, KeptPage, MAX_KEPT_PAGE_BYTES, PageColors, PageIcon, PassHolder,
};
use weaver_server_core::ingest::{self, classify::classify};
use weaver_server_core::persistence::i2p::SiteScripts;
use weaver_server_core::proxies::browsing_proxy::{Reach, Refusal, site_host};
use weaver_server_core::torrents::service::AddSource;
use weaver_server_core::{MAX_TORRENT_FILE_BYTES, SchedulerHandle};

use super::RequestAuthContext;
use super::assets::BaseUrl;
use super::auth::{BrowserSessionPolicy, LoginRateLimiter, login_client_id, resolve_caller};
use address::{ADD, Address, COLORS, LEAVE, Place, Use};
use coding::{Coding, MAX_STEP_UNPACKED_BYTES, MAX_UNPACKED_BYTES};
use cookies::Jar;
use icons::Icons;
use library::{Library, Script};
use page::Page;
use recolor::Recolor;
use style::Style;

// Where every address of a framed site is, beneath the base URL.
pub(super) const SITES: &str = "/i2p/site/";
// The most a page sends to its site: a form, or a file it uploads.
const REQUEST_BODY_LIMIT_BYTES: usize = 8 * 1024 * 1024;
// How long the head of a site's answer is waited for: its stream, the
// request, and what the site takes.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(150);
// How long a torrent file is waited for once its answer has begun.
const TORRENT_TIMEOUT: Duration = Duration::from_secs(150);
// The most torrent files read at once. One more waits.
const TORRENTS_READ: usize = 2;

// A page larger than this is packed and unpacked off the async workers.
const PACKED_INLINE_BYTES: usize = 64 * 1024;

const REFRESH: HeaderName = HeaderName::from_static("refresh");

// What of a browser's request goes to a site. The rest tells it of the
// browser, of Weaver or of what is in front of Weaver.
const ASKED: [HeaderName; 7] = [
    header::ACCEPT,
    header::ACCEPT_LANGUAGE,
    header::CONTENT_TYPE,
    header::CONTENT_LENGTH,
    header::RANGE,
    header::IF_NONE_MATCH,
    header::IF_MODIFIED_SINCE,
];
// What of a site's answer goes to the browser as it is. A policy, a cookie or
// a login of the site's own does not, nor does a `Link`, whose hints no policy
// holds to the site, and what a browser may keep of it is
// `caching`'s to say.
const ANSWERED: [HeaderName; 5] = [
    header::CONTENT_TYPE,
    header::CONTENT_DISPOSITION,
    header::CONTENT_LANGUAGE,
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
    reading: Semaphore,
    library: Library,
    icons: Icons,
}

// Why a frame has no answer of its site's.
enum Failed {
    Refused(Refusal),
    // The pass ended meanwhile.
    Ended,
    TorrentTooLarge,
    NotATorrent,
}

impl From<Refusal> for Failed {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl Failed {
    const fn status(&self) -> StatusCode {
        match self {
            Self::Refused(refusal) => refusal.status(),
            Self::Ended => StatusCode::NOT_FOUND,
            Self::TorrentTooLarge | Self::NotATorrent => StatusCode::BAD_GATEWAY,
        }
    }

    // What the web tells the cause by.
    const fn as_str(&self) -> &'static str {
        match self {
            Self::Refused(refusal) => refusal.as_str(),
            Self::Ended => "ended",
            Self::TorrentTooLarge => "torrent_too_large",
            Self::NotATorrent => "not_a_torrent",
        }
    }

    // In the place of the page a frame turns to: what tells the web, which
    // shows the cause itself.
    fn told(&self) -> Response {
        let mut told = tell(&Tells::Failed {
            reason: self.as_str(),
        });
        *told.status_mut() = self.status();
        told
    }
}

impl IntoResponse for Failed {
    fn into_response(self) -> Response {
        let status = self.status();
        match self {
            Self::Refused(refusal) => (status, refusal.text()).into_response(),
            Self::Ended => status.into_response(),
            Self::TorrentTooLarge => (
                status,
                "The site's torrent file is larger than Weaver takes.\n",
            )
                .into_response(),
            Self::NotATorrent => {
                (status, "The site's torrent could not be read.\n").into_response()
            }
        }
    }
}

// What a pass has the pages of its site do.
#[derive(Clone, Copy)]
struct Manner {
    scripts: SiteScripts,
    colors: PageColors,
}

// What a frame asked for came to: something to show, or a torrent to hold.
enum Answered {
    // A page that a frame which asks for it is then on, and its icon.
    Page(Response, PageIcon),
    Shown(Response),
    Torrent(AddSource),
}

// What a frame is given, which says what holds it and where that leaves it.
enum Given {
    // A page Weaver writes at an address it never asks a site for. It tells
    // the web what to do by script, whether or not the site's own are on.
    Weavers,
    // Another of those, in the place of a page of the site's that failed.
    Failure,
    // A page of the site's, with its icon.
    SitesPage(PageIcon),
    // One of those kept, with its icon.
    KeptPage(PageIcon),
    // Anything else, or why there is nothing for a page to load.
    Sites,
}

// Which of those it was, as the log names it.
#[derive(Clone, Copy, Debug)]
enum Came {
    Weavers,
    Failure,
    SitesPage,
    KeptPage,
    Sites,
}

impl Given {
    fn came(&self) -> Came {
        match self {
            Self::Weavers => Came::Weavers,
            Self::Failure => Came::Failure,
            Self::SitesPage(_) => Came::SitesPage,
            Self::KeptPage(_) => Came::KeptPage,
            Self::Sites => Came::Sites,
        }
    }
}

// How the page a frame set out for ended.
#[derive(Clone, Copy, Debug)]
enum Ended {
    // All of it was sent.
    Whole,
    // It could not be read to its end.
    BrokeOff,
    // The browser left before its end.
    Left,
}

// Tells the log how the page a frame set out for ended, once it has. It names
// no site.
struct Followed {
    since: Instant,
    bytes: u64,
    ended: Ended,
}

impl Followed {
    fn ends(mut self, ended: Ended) {
        self.ended = ended;
    }
}

impl Drop for Followed {
    fn drop(&mut self) {
        tracing::info!(
            ended = ?self.ended,
            bytes = self.bytes,
            took_ms = self.since.elapsed().as_millis() as u64,
            "I2P frame page ended"
        );
    }
}

// `response` as it is, with the log told how its body ended.
fn followed(response: Response, since: Instant) -> Response {
    let (mut parts, body) = response.into_parts();
    // It keeps the length it tells, which a stream has none of.
    if let Some(length) = body.size_hint().exact()
        && !parts.headers.contains_key(header::CONTENT_LENGTH)
    {
        parts.headers.insert(header::CONTENT_LENGTH, length.into());
    }
    let told = Followed {
        since,
        bytes: 0,
        ended: Ended::Left,
    };
    let body = Body::from_stream(stream::try_unfold(
        (body, told),
        |(mut body, mut told)| async move {
            match chunk(&mut body).await {
                None => {
                    told.ends(Ended::Whole);
                    Ok(None)
                }
                Some(Err(error)) => {
                    told.ends(Ended::BrokeOff);
                    Err(error)
                }
                Some(Ok(next)) => {
                    told.bytes += next.len() as u64;
                    Ok(Some((next, (body, told))))
                }
            }
        },
    ));
    Response::from_parts(parts, body)
}

// What a page of Weaver's tells the web, which reads it in
// `apps/weaver-web/src/lib/i2p.ts`.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum Tells<'a> {
    // A torrent may be held. A site can read the page that tells it, and can
    // tell the web the same itself, so it says nothing of the torrent.
    Held,
    // Another site is to be shown.
    Leave { host: &'a str, path: &'a str },
    // The page asked for did not come, by the code of its cause.
    Failed { reason: &'a str },
}

impl I2pSites {
    pub(super) fn new(
        reach: impl Fn() -> Option<Reach> + Send + Sync + 'static,
        library: Library,
    ) -> Self {
        Self(Arc::new(Shared {
            reach: Box::new(reach),
            cookies: Jar::default(),
            failures: LoginRateLimiter::default(),
            reading: Semaphore::new(TORRENTS_READ),
            library,
            icons: Icons::default(),
        }))
    }

    // The way browsing takes now, on whatever route it has by then.
    pub(super) fn of(handle: SchedulerHandle) -> Self {
        let reach = move || Some(handle.proxy_runtime()?.network.i2p_browsing_reach());
        Self::new(reach, library::built)
    }
}

pub(super) fn routes(sites: I2pSites) -> Router {
    let site = || get(site_handler).post(site_handler);
    Router::new()
        .route("/i2p/site/{pass}/{host}/", site())
        .route("/i2p/site/{pass}/{host}/{*path}", site())
        .route_layer(RequestBodyLimitLayer::new(REQUEST_BODY_LIMIT_BYTES))
        .route("/i2p/icon/{host}", get(icons::icon_handler))
        .layer(Extension(sites))
}

// The parts of a framed site's address, none of them decoded: the pass, the
// host, and the path with its first slash.
fn parts(path: &str) -> Option<(&str, &str, &str)> {
    let (pass, rest) = path.strip_prefix(SITES)?.split_once('/')?;
    let (host, _) = rest.split_once('/')?;
    Some((pass, host, rest.get(host.len()..)?))
}

// Where the browser says it shows what it asks for.
#[derive(Clone, Copy)]
enum Shows {
    // As the page of a tab or window.
    AsAPage,
    // As the page of a frame.
    InAFrame,
    // On a page: what it loads, or its scripts ask for.
    OnAPage,
    // It does not say, as a browser does not on every connection. It takes a
    // page, so it may be any of these, of which the first alone is refused.
    Unsaid,
}

impl Shows {
    fn of(headers: &HeaderMap) -> Self {
        let dest = headers
            .get("sec-fetch-dest")
            .and_then(|dest| dest.to_str().ok());
        let Some(dest) = dest else {
            // What a page loads, as an image, may be answered with a page all
            // the same, but is not asked for as one.
            let takes_page = text(headers, header::ACCEPT)
                .is_none_or(|takes| takes.to_ascii_lowercase().contains("text/html"));
            return if takes_page {
                Self::Unsaid
            } else {
                Self::OnAPage
            };
        };
        let is = |name: &str| dest.eq_ignore_ascii_case(name);
        if is("document") {
            Self::AsAPage
        } else if is("iframe") || is("frame") {
            Self::InAFrame
        } else {
            Self::OnAPage
        }
    }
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
    let since = Instant::now();
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    let client = login_client_id(&auth.security, request.headers(), peer);
    if shared.failures.too_many_from(&client) {
        tracing::info!("I2P frame refused: too many failed passes");
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }
    let uri = request.uri().clone();
    let given = parts(uri.path())
        .filter(|(_, host, _)| site_host(host).as_deref() == Some(*host))
        .and_then(|(pass, host, path)| Some((pass, host, path, passes.holder(pass, host)?)));
    let Some((pass, host, path, (holder, scripts, look))) = given else {
        shared.failures.record_failure_from(&client);
        tracing::info!("I2P frame refused: no such pass");
        return refused();
    };
    let manner = Manner {
        scripts,
        colors: look.page_colors(),
    };
    if !signed_in(&auth, &holder).await {
        passes.end(pass);
        tracing::info!("I2P frame refused: its session is not the pass's");
        return refused();
    }
    shared.failures.record_success_from(&client);
    if let Err(status) = super::i2p_browsing::browsing_on(&auth.db).await {
        return status.into_response();
    }
    // A site is shown in Weaver's frame alone. As a page of its own nothing
    // holds where its scripts take it, so it is not shown as one.
    let in_a_frame = match Shows::of(request.headers()) {
        Shows::AsAPage => return StatusCode::FORBIDDEN.into_response(),
        Shows::InAFrame | Shows::Unsaid => true,
        Shows::OnAPage => false,
    };
    let (path, place) = address::unmarked(path);
    let gets = request.method() == Method::GET;

    let target = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.to_owned(),
    };
    let Some(address) = Address::new(&base_url, pass, host, &target, place) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(site) = own_site(request.headers(), &address) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    // The page the site's own frame turns to. That it sets out is told as it
    // asks, by GET or by a form alike. Where it is then is only what a GET
    // shows, as that alone can be asked for again.
    let turns = in_a_frame && place == Place::Site;
    let kept = if turns {
        passes.sets_out(pass, host, gets.then_some(target.as_str()))
    } else {
        None
    };
    let kept = match kept {
        Some(page) => {
            let again = shown_again(page).await;
            if again.is_none() {
                passes.forget(pass, host, &target);
            }
            again
        }
        None => None,
    };
    // Told as it is asked for: the frame may be on another page once it comes.
    let icon = gets && place == Place::Site && passes.is_icon(pass, host, &target);
    let own = target.strip_prefix('/').unwrap_or_default();
    let (given, mut response) = if let Some((page, icon)) = kept {
        (Given::KeptPage(icon), page)
    } else if let Some(to) = own.strip_prefix(LEAVE) {
        (Given::Weavers, leave(to))
    } else if let Some(script) = own.strip_prefix(COLORS) {
        let answer = match manner.colors {
            PageColors::Library => {
                library::answer(shared.library, script, request.method(), request.headers()).await
            }
            PageColors::Sites | PageColors::Rewritten(_) => refused(),
        };
        (Given::Sites, answer)
    } else {
        let answered = match own.strip_prefix(ADD) {
            Some(given) => magnet(given),
            None => {
                shared
                    .ask(&address, manner, host, path, &target, request)
                    .await
            }
        };
        match answered {
            Ok(Answered::Page(page, icon)) => Ok((Given::SitesPage(icon), page)),
            Ok(Answered::Shown(shown)) if icon => {
                let saved = shared.saving_icon(&auth.db, host, shown);
                Ok((Given::Sites, saved))
            }
            Ok(Answered::Shown(shown)) => Ok((Given::Sites, shown)),
            Ok(Answered::Torrent(source)) => hold(&passes, pass, host, source)
                .await
                .map(|told| (Given::Weavers, told)),
            Err(failed) => Err(failed),
        }
        .unwrap_or_else(|failed| {
            if turns {
                (Given::Failure, failed.told())
            } else {
                (Given::Sites, failed.into_response())
            }
        })
    };
    if turns {
        tracing::info!(
            came = ?given.came(),
            status = response.status().as_u16(),
            gets,
            scripts = ?manner.scripts,
            colors = ?manner.colors,
            waited_ms = since.elapsed().as_millis() as u64,
            "I2P frame set out"
        );
    }
    // Weaver's own pages run their own script, whatever the site's may do, and
    // are in no colours but theirs.
    let held = match given {
        Given::Weavers | Given::Failure => Manner {
            scripts: SiteScripts::On,
            colors: PageColors::Sites,
        },
        Given::SitesPage(_) | Given::KeptPage(_) | Given::Sites => manner,
    };
    // The page the site's own frame is on now, and none while that is one of
    // Weaver's. What is asked for otherwise leaves it where it was.
    if turns {
        match given {
            Given::Weavers => passes.set_page(pass, host, None),
            // Where it can be asked for again.
            Given::Failure => {
                let at = gets.then(|| (target.as_str(), PageIcon::default()));
                passes.set_page(pass, host, at);
            }
            Given::SitesPage(icon) if gets => {
                passes.set_page(pass, host, Some((&target, icon.clone())));
                passes.arrives(pass, host);
                passes.forget(pass, host, &target);
                if response.status() == StatusCode::OK {
                    let copy = Sending {
                        passes: passes.clone(),
                        pass: pass.to_owned(),
                        host: host.to_owned(),
                        at: target,
                        headers: response.headers().clone(),
                        icon,
                        sent: Vec::new(),
                    };
                    response = response.map(|body| copied(body, copy));
                }
            }
            Given::KeptPage(icon) => {
                passes.set_page(pass, host, Some((&target, icon)));
                passes.arrives(pass, host);
            }
            Given::SitesPage(_) | Given::Sites => {}
        }
        response = followed(response, since);
    }
    let policy = policy(&site, held);
    let Ok(policy) = HeaderValue::try_from(policy) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_SECURITY_POLICY, policy);
    for (name, value) in [
        (header::X_FRAME_OPTIONS, "SAMEORIGIN"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        // The page's own requests come from an origin of no name.
        (header::ACCESS_CONTROL_ALLOW_ORIGIN, "null"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    // Only an answer of the site's says otherwise.
    headers
        .entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    response
}

// Run `work` on a page of `bytes`, off the async workers if it is a large one.
async fn on_a_page<T: Send + 'static>(
    bytes: usize,
    work: impl FnOnce() -> Option<T> + Send + 'static,
) -> Option<T> {
    if bytes <= PACKED_INLINE_BYTES {
        work()
    } else {
        tokio::task::spawn_blocking(work).await.ok().flatten()
    }
}

// A page that was kept, and its icon. None where it does not unpack to what was
// sent.
async fn shown_again(page: KeptPage) -> Option<(Response, PageIcon)> {
    let (headers, icon) = (page.headers.clone(), page.icon.clone());
    let sent = on_a_page(page.length, move || page.unpack()).await?;
    let mut response = Response::new(Body::from(sent));
    *response.headers_mut() = headers;
    Some((response, icon))
}

// The page at `at` that is being sent, so far, to be kept for `pass`.
struct Sending {
    passes: I2pSitePasses,
    pass: String,
    host: String,
    at: String,
    headers: HeaderMap,
    icon: PageIcon,
    sent: Vec<u8>,
}

impl Sending {
    // None once it is too large to keep.
    fn with(mut self, next: &[u8]) -> Option<Self> {
        if next.len() > MAX_KEPT_PAGE_BYTES.saturating_sub(self.sent.len()) {
            return None;
        }
        self.sent.extend_from_slice(next);
        Some(self)
    }

    async fn keep(self) {
        let Self {
            passes,
            pass,
            host,
            at,
            headers,
            icon,
            sent,
        } = self;
        let sent_bytes = sent.len();
        let pack = move || KeptPage::pack(headers, icon, &sent);
        if let Some(page) = on_a_page(sent_bytes, pack).await {
            passes.keep(&pass, &host, &at, page);
        }
    }
}

// `body` as it comes, and kept once all of it is sent. One that breaks off, or
// that the browser leaves, is not.
fn copied(body: Body, copy: Sending) -> Body {
    Body::from_stream(stream::try_unfold(
        (body, Some(copy)),
        |(mut body, copy)| async move {
            match chunk(&mut body).await.transpose()? {
                Some(next) => {
                    let copy = copy.and_then(|copy| copy.with(&next));
                    Ok::<_, axum::Error>(Some((next, (body, copy))))
                }
                None => {
                    if let Some(copy) = copy {
                        copy.keep().await;
                    }
                    Ok(None)
                }
            }
        },
    ))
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

// A framed site's own addresses, as a policy names them. It names a host, so it
// is the one this was asked on; one of `http` covers `https` too. A host of
// other than visible characters, which no header carries, is none.
fn own_site(headers: &HeaderMap, address: &Address) -> Option<String> {
    let asked = super::routes::host_header_authority(headers).ok()??;
    let mut here = super::i2p_browsing::plain_host(asked.host())?;
    if let Some(port) = asked.port() {
        here = format!("{here}:{port}");
    }
    let site = format!("http://{here}{}/", address.root());
    HeaderValue::from_str(&site).is_ok().then_some(site)
}

// What holds a page to its own site through Weaver, whatever its scripts do.
// What a page carries itself, as `data:` or `blob:`, it may show and run but not
// frame, start a worker from or connect to. With its scripts off it runs none,
// and what styles it is inline or its site's. Where Weaver's library makes it
// dark, it runs the two scripts of that, by their whole addresses, and still
// none of its own.
fn policy(site: &str, manner: Manner) -> String {
    let runs = match (manner.scripts, manner.colors) {
        // The library's are among the site's own addresses.
        (SiteScripts::On, PageColors::Sites | PageColors::Rewritten(_) | PageColors::Library) => {
            format!(
                "sandbox allow-scripts allow-forms allow-downloads; \
             default-src {site} 'unsafe-inline' 'unsafe-eval' data: blob:"
            )
        }
        (SiteScripts::Off, PageColors::Library) => {
            let [library, start] = Script::ALL.map(Script::path);
            format!(
                "sandbox allow-scripts allow-forms allow-downloads; \
                 default-src {site} data: blob:; script-src {site}{library} {site}{start}; \
                 style-src {site} 'unsafe-inline'"
            )
        }
        (SiteScripts::Off, PageColors::Sites | PageColors::Rewritten(_)) => format!(
            "sandbox allow-forms allow-downloads; \
             default-src {site} data: blob:; script-src 'none'; \
             style-src {site} 'unsafe-inline'"
        ),
    };
    format!(
        "{runs}; \
         connect-src {site}; frame-src {site}; child-src {site}; worker-src {site}; \
         object-src 'none'; webrtc 'block'; \
         form-action {site}; frame-ancestors 'self'; base-uri 'none'"
    )
}

// The magnet link of an address that gives Weaver one. `given` is what
// follows [`ADD`].
fn magnet(given: &str) -> Result<Answered, Failed> {
    let link = given.strip_prefix('?').and_then(address::link);
    let link = link.ok_or(Failed::NotATorrent)?;
    Ok(Answered::Torrent(AddSource::Magnet(link)))
}

// Hold a torrent for the session of `pass`, and answer with the page that
// tells the web to ask what is held. The web then takes the frame back to the
// page that led to it.
async fn hold(
    passes: &I2pSitePasses,
    pass: &str,
    host: &str,
    source: AddSource,
) -> Result<Response, Failed> {
    let (source, told) = source.told().await.map_err(|_| Failed::NotATorrent)?;
    if !passes.hold(pass, host, source, told) {
        return Err(Failed::Ended);
    }
    Ok(tell(&Tells::Held))
}

// The page that tells the web `tells`, and does nothing else.
fn tell(tells: &Tells<'_>) -> Response {
    let Ok(message) = weaver_json::to_string(tells) else {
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

// The page that asks the web to show another site. `to` is what follows
// [`LEAVE`]: that site's host and path.
fn leave(to: &str) -> Response {
    let to = to.strip_prefix('/').unwrap_or_default();
    let (host, path) = to.split_at(to.find('/').unwrap_or(to.len()));
    let Some(host) = site_host(host) else {
        return refused();
    };
    let path = if path.is_empty() { "/" } else { path };
    tell(&Tells::Leave { host: &host, path })
}

impl Shared {
    async fn ask(
        &self,
        address: &Address,
        manner: Manner,
        host: &str,
        path: &str,
        target: &str,
        request: Request,
    ) -> Result<Answered, Failed> {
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
        headers.insert(header::ACCEPT_ENCODING, coding::asked(&given.headers));
        if let Some(cookies) = self.cookies.of(host, path, Timestamp::now()) {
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
        *asked.method_mut() = given.method.clone();

        let answer = tokio::time::timeout(ANSWER_TIMEOUT, reach.fetch(asked))
            .await
            .map_err(|_| Refusal::TimedOut)??;
        let (answer, body) = answer.into_parts();
        self.cookies.keep(
            host,
            path,
            answer.headers.get_all(header::SET_COOKIE).iter(),
            Timestamp::now(),
        );
        let mut body = Body::new(body);
        let answers = answer.status.is_success() && given.method != Method::HEAD;
        let coding = Coding::of(&answer.headers);
        let mut opening = Vec::new();
        if answers && names_torrent(path) {
            let read = coding::opened(body, coding, OPENING_BYTES);
            let read = tokio::time::timeout(ANSWER_TIMEOUT, read).await;
            (opening, body) = read
                .map_err(|_| Refusal::TimedOut)?
                .map_err(|_| Refusal::BadAnswer)?;
        }
        let content_type = text(&answer.headers, header::CONTENT_TYPE).unwrap_or_default();
        let kind = Kind::of(content_type, path, &opening);
        if answers && kind == Kind::Torrent {
            if coding == Coding::Other {
                return Err(Refusal::BadAnswer.into());
            }
            // One step more than is taken, so that `torrent_file` tells one
            // too large from one that does not unpack.
            let most = MAX_TORRENT_FILE_BYTES + MAX_STEP_UNPACKED_BYTES;
            let body = coding::unpacked(body, coding, most);
            let read = async {
                let _reading = self.reading.acquire().await;
                torrent_file(body, MAX_TORRENT_FILE_BYTES).await
            };
            let read = tokio::time::timeout(TORRENT_TIMEOUT, read).await;
            let read = read.map_err(|_| Refusal::TimedOut)??;
            return Ok(Answered::Torrent(AddSource::Metainfo(read)));
        }
        let rewriting = Rewriter::of(address, manner, kind, &answer)?;
        let (shown, icon) = shown(
            address,
            rewriting,
            kind,
            &given.method,
            &answer,
            coding,
            body,
        )?;
        Ok(if kind == Kind::Page && turns_to(&answer) {
            Answered::Page(shown, icon)
        } else {
            Answered::Shown(shown)
        })
    }
}

// Whether a frame turns to what it is answered with: not one that sends it on,
// has nothing to show, or is saved as a file.
fn turns_to(answer: &Parts) -> bool {
    let saved = text(&answer.headers, header::CONTENT_DISPOSITION)
        .and_then(|given| given.split(';').next())
        .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("attachment"));
    let empty = matches!(
        answer.status,
        StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT
    );
    !answer.status.is_redirection() && !empty && !saved
}

fn text(headers: &HeaderMap, name: HeaderName) -> Option<&str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

// The next bytes of `body`, or none at its end.
async fn chunk(body: &mut Body) -> Option<Result<Bytes, axum::Error>> {
    loop {
        let next = std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await?;
        match next.map(|frame| frame.into_data()) {
            Ok(Ok(chunk)) => return Some(Ok(chunk)),
            // Trailers, which nothing here reads.
            Ok(Err(_)) => {}
            Err(error) => return Some(Err(error)),
        }
    }
}

// All of a torrent file, unless it is larger than `most` bytes.
async fn torrent_file(mut body: Body, most: usize) -> Result<Vec<u8>, Failed> {
    if body.size_hint().lower() > most as u64 {
        return Err(Failed::TorrentTooLarge);
    }
    let mut read = Vec::new();
    while let Some(chunk) = chunk(&mut body).await {
        let chunk = chunk.map_err(|_| Refusal::BadAnswer)?;
        if chunk.len() > most.saturating_sub(read.len()) {
            return Err(Failed::TorrentTooLarge);
        }
        read.extend_from_slice(&chunk);
    }
    Ok(read)
}

// What a site answers with, as far as it is told from the rest here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Page,
    Style,
    Torrent,
    Other,
}

// The bytes a torrent file is told by.
const OPENING_BYTES: usize = 2;

fn names_torrent(path: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, extension)| extension.eq_ignore_ascii_case("torrent"))
}

impl Kind {
    // `opening` is the first bytes of an answer to a `path` that names a
    // torrent file. A site may send one under any type, or a page to sign in
    // on in its place.
    fn of(content_type: &str, path: &str, opening: &[u8]) -> Self {
        let kind = content_type.split(';').next().unwrap_or_default().trim();
        let is = |name: &str| kind.eq_ignore_ascii_case(name);
        if is("application/x-bittorrent")
            || (names_torrent(path) && matches!(classify(opening), ingest::Kind::Metainfo))
        {
            Self::Torrent
        } else if is("text/html") || is("application/xhtml+xml") {
            Self::Page
        } else if is("text/css") {
            Self::Style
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

// What a frame is given of an answer, and the icon it names if it is a page.
fn shown(
    address: &Address,
    (rewriting, icon): (Option<Rewriter>, PageIcon),
    kind: Kind,
    method: &Method,
    answer: &Parts,
    coding: Coding,
    body: Body,
) -> Result<(Response, PageIcon), Refusal> {
    let (status, site) = (answer.status, &answer.headers);
    let text = |name: HeaderName| text(site, name);
    // What does not unpack here cannot be rewritten.
    if rewriting.is_some() && coding == Coding::Other {
        return Err(Refusal::BadAnswer);
    }

    let mut headers = caching::headers(kind, method, status, site);
    let passed = if rewriting.is_none() && status != StatusCode::NOT_MODIFIED {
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

    let mut response = Response::new(match rewriting {
        Some(rewriter) => rewritten(coding::unpacked(body, coding, MAX_UNPACKED_BYTES), rewriter),
        None => body,
    });
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok((response, icon))
}

enum Rewriter {
    Page(Box<Page>),
    // What brings its colours to a scheme reads what the first has written.
    Style(Box<(Address, Style, Option<Recolor>)>),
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
    // What rewrites an answer, if anything does, and the icon it names if it is
    // a page.
    fn of(
        address: &Address,
        Manner { scripts, colors }: Manner,
        kind: Kind,
        answer: &Parts,
    ) -> Result<(Option<Self>, PageIcon), Refusal> {
        let icon = PageIcon::default();
        let rewriter = match kind {
            // It has no body: the browser has the one it asked about.
            _ if answer.status == StatusCode::NOT_MODIFIED => None,
            Kind::Page => {
                let given = text(&answer.headers, header::CONTENT_TYPE).unwrap_or_default();
                let page = Page::new(address, charset(given), scripts, colors, icon.clone());
                Some(Self::Page(Box::new(page.ok_or(Refusal::BadAnswer)?)))
            }
            Kind::Style => Some(Self::Style(Box::new((
                address.clone(),
                Style::new(),
                colors.rewritten_to().map(Recolor::new),
            )))),
            Kind::Torrent | Kind::Other => None,
        };
        Ok((rewriter, icon))
    }

    fn push(&mut self, chunk: &[u8]) -> Result<Vec<u8>, Unreadable> {
        match self {
            Self::Page(page) => page.push(chunk).map_err(|_| Unreadable),
            Self::Style(parts) => {
                let (address, style, recolor) = &mut **parts;
                sheet(address, style, recolor.as_mut(), chunk, false)
            }
        }
    }

    fn end(self) -> Result<Vec<u8>, Unreadable> {
        match self {
            Self::Page(page) => page.end().map_err(|_| Unreadable),
            Self::Style(parts) => {
                let (address, mut style, mut recolor) = *parts;
                let mut out = sheet(&address, &mut style, recolor.as_mut(), &[], true)?;
                if let Some(recolor) = recolor {
                    recolor.end(&mut out);
                }
                Ok(out)
            }
        }
    }
}

fn sheet(
    address: &Address,
    style: &mut Style,
    recolor: Option<&mut Recolor>,
    chunk: &[u8],
    last: bool,
) -> Result<Vec<u8>, Unreadable> {
    let mut out = Vec::with_capacity(chunk.len());
    style
        .push(address, chunk, last, &mut out)
        .map_err(|_| Unreadable)?;
    if let Some(recolor) = recolor {
        let given = std::mem::take(&mut out);
        recolor.push(&given, &mut out);
    }
    Ok(out)
}

fn rewritten(body: Body, rewriter: Rewriter) -> Body {
    Body::from_stream(stream::try_unfold(
        Some((body, rewriter)),
        |state| async move {
            let Some((mut body, mut rewriter)) = state else {
                return Ok(None);
            };
            loop {
                let (out, state) = match chunk(&mut body).await {
                    None => (rewriter.end()?, None),
                    Some(Err(_)) => return Err(Unreadable),
                    Some(Ok(chunk)) => (rewriter.push(&chunk)?, Some((body, rewriter))),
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
pub(super) mod tests;
