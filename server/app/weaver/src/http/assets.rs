// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};

use axum::extract::{ConnectInfo, Extension};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use graphql_turbo::resolver_utils::EnumType;
use rust_embed::Embed;
use std::net::SocketAddr;
use weaver_server_api::settings::appearance::{AppearanceStore, WebAppearance};

use weaver_server_core::auth::LoginAuthCache;
use weaver_server_core::runtime::environment::DeploymentEnvironment;
use weaver_server_core::security::{RuntimeSecurityConfig, ip_is_loopback};

// A text asset is embedded as its Brotli copy alone: the build writes
// `<name>.br` beside each one, and the plain file stays out of the binary.
// `asset_response` sends that copy as it is, or makes the other forms from it.
#[derive(Embed)]
#[folder = "../../../apps/weaver-web/dist/"]
#[exclude = "*.js"]
#[exclude = "*.css"]
#[exclude = "*.svg"]
#[exclude = "*.webmanifest"]
#[exclude = "*.json"]
#[exclude = "*.gz"]
struct FrontendAssets;

/// The form an asset is sent in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AssetEncoding {
    Brotli,
    Gzip,
    Identity,
}

/// Why a form other than the embedded one could not be made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AssetCopyError {
    /// The embedded Brotli copy did not decode.
    Decode,
    /// The decoded asset did not compress.
    Encode,
    /// The worker making the copy ended before it answered.
    Worker,
}

// The gzip form of each asset a browser asked for that way, made once from
// the Brotli copy. It holds at most one entry per embedded text asset, and
// none until a browser that does not take Brotli asks.
static GZIP_COPIES: LazyLock<RwLock<HashMap<String, Bytes>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// The best form the request takes: Brotli unless gzip is rated above it,
/// and the plain asset when it takes neither.
fn preferred_encoding(headers: &HeaderMap) -> AssetEncoding {
    let Some(value) = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|value| value.to_str().ok())
    else {
        return AssetEncoding::Identity;
    };
    let brotli = accepted_quality(value, "br");
    let gzip = accepted_quality(value, "gzip");
    if brotli <= 0.0 && gzip <= 0.0 {
        AssetEncoding::Identity
    } else if brotli >= gzip {
        AssetEncoding::Brotli
    } else {
        AssetEncoding::Gzip
    }
}

/// The weight `Accept-Encoding` gives one coding: its own entry, else the
/// wildcard's, else none. A weight that does not parse counts as refused.
pub(super) fn accepted_quality(value: &str, encoding: &str) -> f32 {
    let mut wildcard = None;
    let mut named = None;
    for entry in value.split(',') {
        let mut parts = entry.trim().split(';');
        let token = parts.next().unwrap_or("").trim();
        if token.is_empty() {
            continue;
        }
        let mut quality = 1.0_f32;
        for parameter in parts {
            if let Some(raw) = parameter.trim().strip_prefix("q=") {
                quality = raw
                    .parse::<f32>()
                    .ok()
                    .filter(|quality| (0.0..=1.0).contains(quality))
                    .unwrap_or(0.0);
            }
        }
        if token.eq_ignore_ascii_case(encoding) {
            named = Some(quality);
        } else if token == "*" {
            wildcard = Some(quality);
        }
    }
    named.or(wildcard).unwrap_or(0.0)
}

fn brotli_decoded(brotli: &[u8]) -> Result<Vec<u8>, AssetCopyError> {
    let mut plain = Vec::new();
    brotli::Decompressor::new(brotli, 4096)
        .read_to_end(&mut plain)
        .map_err(|_| AssetCopyError::Decode)?;
    Ok(plain)
}

fn gzip_from_brotli(brotli: &[u8]) -> Result<Vec<u8>, AssetCopyError> {
    let plain = brotli_decoded(brotli)?;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    encoder
        .write_all(&plain)
        .map_err(|_| AssetCopyError::Encode)?;
    encoder.finish().map_err(|_| AssetCopyError::Encode)
}

/// The plain asset, decoded off the async runtime for this one request.
async fn plain_copy(brotli: Cow<'static, [u8]>) -> Result<Bytes, AssetCopyError> {
    tokio::task::spawn_blocking(move || brotli_decoded(&brotli))
        .await
        .map_err(|_| AssetCopyError::Worker)?
        .map(Bytes::from)
}

/// The gzip form, made off the async runtime the first time and kept.
async fn gzip_copy(path: &str, brotli: Cow<'static, [u8]>) -> Result<Bytes, AssetCopyError> {
    let kept = GZIP_COPIES
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(path)
        .cloned();
    if let Some(kept) = kept {
        return Ok(kept);
    }
    let made = tokio::task::spawn_blocking(move || gzip_from_brotli(&brotli))
        .await
        .map_err(|_| AssetCopyError::Worker)?
        .map(Bytes::from)?;
    Ok(GZIP_COPIES
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(path.to_string())
        .or_insert(made)
        .clone())
}

/// A built asset in the best form the request takes, or none when the build
/// holds no such file.
async fn asset_response(path: &str, headers: &HeaderMap) -> Option<Response> {
    match packed(path) {
        Some(brotli) => Some(packed_response(path, brotli, headers).await),
        // An image or a font: embedded as it is, and sent as it is.
        None => FrontendAssets::get(path).map(|file| sent(path, None, file.data.into())),
    }
}

/// The Brotli copy of a built text asset, if the build holds it.
pub(super) fn packed(path: &str) -> Option<Cow<'static, [u8]>> {
    FrontendAssets::get(&format!("{path}.br")).map(|file| file.data)
}

fn sent(path: &str, encoding: Option<&'static str>, body: axum::body::Body) -> Response {
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    // Hashed assets (Vite output in assets/) are immutable - cache for 1 year.
    // Everything else (sw.js, manifest, etc.) gets no-cache.
    let cache_control = if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    let mut response = (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime.as_ref().to_string()),
            (header::CACHE_CONTROL, cache_control.to_string()),
        ],
        body,
    )
        .into_response();
    if let Some(encoding) = encoding {
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
    }
    response
}

/// The text asset at `path`, whose Brotli copy is `brotli`, in the best form
/// the request takes.
pub(super) async fn packed_response(
    path: &str,
    brotli: Cow<'static, [u8]>,
    headers: &HeaderMap,
) -> Response {
    let copy = match preferred_encoding(headers) {
        AssetEncoding::Brotli => Ok((Some("br"), axum::body::Body::from(brotli))),
        AssetEncoding::Gzip => gzip_copy(path, brotli)
            .await
            .map(|gzip| (Some("gzip"), gzip.into())),
        AssetEncoding::Identity => plain_copy(brotli).await.map(|plain| (None, plain.into())),
    };
    let mut response = match copy {
        Ok((encoding, body)) => sent(path, encoding, body),
        Err(cause) => {
            tracing::warn!(
                ?cause,
                path,
                "a web asset could not be sent in the form asked for"
            );
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    };
    response
        .headers_mut()
        .insert(header::VARY, HeaderValue::from_static("accept-encoding"));
    response
}

#[derive(Clone)]
pub(super) struct BaseUrl(pub(super) Arc<String>);

// A built asset found by its source name, for a page that is not the web
// app and so cannot learn the content hash the build put in the file name.
//
// Vite names a file `<stem>-<hash>.<extension>` with an eight-character
// hash; matching on the hash's length keeps `weaver-loading` from finding
// `weaver-loading-still`.
pub(super) fn built_asset(stem: &str, extension: &str) -> Option<Cow<'static, [u8]>> {
    FrontendAssets::iter()
        .find(|path| is_built_asset(path, stem, extension))
        .and_then(|path| FrontendAssets::get(&path))
        .map(|file| file.data)
}

fn is_built_asset(path: &str, stem: &str, extension: &str) -> bool {
    path.strip_prefix("assets/")
        .and_then(|name| name.strip_prefix(stem))
        .and_then(|rest| rest.strip_prefix('-'))
        .and_then(|rest| rest.strip_suffix(extension))
        .and_then(|rest| rest.strip_suffix('.'))
        .is_some_and(|hash| hash.len() == 8)
}

// Public values used to render the web entry document before scripts run.
struct SpaEntry<'a> {
    base_url: &'a str,
    appearance: WebAppearance,
}

fn rewrite_index_html(raw: &[u8], entry: &SpaEntry<'_>) -> Vec<u8> {
    let base_url = entry.base_url;
    let appearance = &entry.appearance;
    // Every attribute comes from a closed GraphQL enum.
    let attributes = format!(
        "data-palette=\"{}\" data-mode=\"{}\" data-accent=\"{}\"",
        appearance.palette.name(),
        appearance.mode.name(),
        appearance.accent.map_or_default(|accent| accent.name()),
    );
    let html = String::from_utf8_lossy(raw).replacen("data-appearance-root", &attributes, 1);
    let html = if base_url.is_empty() {
        html
    } else {
        let html = html.replace(
            "<base href=\"/\" />",
            &format!("<base href=\"{base_url}/\" />"),
        );
        html.replace(
            "</head>",
            &format!(
                "<script>window.__WEAVER_BASE__={}</script>\n  </head>",
                weaver_json::to_string(base_url).unwrap_or_default()
            ),
        )
    };
    html.into_bytes()
}

#[expect(
    clippy::too_many_arguments,
    reason = "Axum extracts independent request and application state"
)]
pub(super) async fn static_handler(
    uri: Uri,
    headers: HeaderMap,
    Extension(BaseUrl(base_url)): Extension<BaseUrl>,
    Extension(appearance): Extension<AppearanceStore>,
    Extension(super::SessionToken(session_token)): Extension<super::SessionToken>,
    Extension(auth_cache): Extension<LoginAuthCache>,
    Extension(security): Extension<RuntimeSecurityConfig>,
    setup_challenge: Option<Extension<super::setup_code::SetupChallenge>>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');

    // Static assets remain public so that both login and setup-required pages
    // can load. The SPA entry itself is always handled below, including the
    // exact /index.html path.
    if !path.is_empty()
        && path != "index.html"
        && let Some(response) = asset_response(path, &headers).await
    {
        return response;
    }
    // The shell is a page, for a browser showing one. A program asking for a
    // path there is nothing at (a download client trying another client's
    // address) is told so, and is not handed a page to read as its answer.
    if !path.is_empty() && path != "index.html" && !asks_for_a_page(&headers) {
        return StatusCode::NOT_FOUND.into_response();
    }

    let entry = SpaEntry {
        base_url: &base_url,
        appearance: appearance.current(),
    };
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    // How this deployment is packaged decides which recovery page applies.
    let deployment =
        weaver_server_core::runtime::environment::detect_runtime_environment().deployment;
    if setup_challenge
        .as_ref()
        .is_some_and(|Extension(challenge)| challenge.is_available())
    {
        // A fresh authenticated install is intentionally reachable far enough
        // to load the wizard from any browser. The one-time startup code is
        // the admission proof for the setup write; peer address is no longer
        // an unreliable substitute for operator intent.
        return spa_entry_response(&entry, false, &session_token, &security);
    }
    if security.authenticated_access_mode()
        && auth_cache.snapshot().is_none()
        && setup_challenge.is_none()
        // The Android app's server is set up without a login: its own window
        // is the owner, and any other browser gets the sign-in page.
        && !security.device_session_open()
    {
        return SETUP_RECOVERY_REQUIRED_PAGE.response_for(&security, peer, &headers, deployment);
    }
    entry_response(
        &headers,
        &entry,
        &session_token,
        &auth_cache,
        &security,
        peer,
        deployment,
    )
}

// The entry decision, split out from [`static_handler`] so the deployment
// shape can be supplied rather than detected: a test that asserts the native
// page would otherwise pass or fail depending on whether the suite itself is
// running inside a container.
fn entry_response(
    headers: &HeaderMap,
    entry: &SpaEntry<'_>,
    session_token: &str,
    auth_cache: &LoginAuthCache,
    security: &RuntimeSecurityConfig,
    peer: Option<SocketAddr>,
    deployment: DeploymentEnvironment,
) -> Response {
    // Both interfaces render sign-in from auth status. Serving the public shell
    // grants no session; HTTP and WebSocket operations still authenticate it.
    if security.authenticated_access_mode() {
        return spa_entry_response(entry, false, session_token, security);
    }

    let cached_auth = auth_cache.snapshot();
    // Trusted-network sessions only apply while login protection is disabled.
    let trusted_peer = cached_auth.is_none() && security.is_trusted_client(peer, headers);

    if cached_auth.is_none() && !trusted_peer {
        if !super::auth::legacy_setup_available(security) {
            return BROWSER_ACCESS_RESTRICTED_PAGE
                .response_for(security, peer, headers, deployment);
        }
        // Legacy recovery requires an explicit reset on configured installs.
        if !security
            .resolve_client_ip(peer, headers)
            .is_some_and(ip_is_loopback)
        {
            // A browser the wizard endpoint would refuse must not be handed
            // the form on every visit forever. Three situations share this
            // shape; each gets the page that tells it the truth.
            if security.security_configured() {
                // The operator already answered — a no-login install
                // answering network-wide is the common case. Nothing is
                // pending; this browser is simply not admitted.
                return BROWSER_ACCESS_RESTRICTED_PAGE
                    .response_for(security, peer, headers, deployment);
            }
            return if matches!(
                deployment,
                DeploymentEnvironment::Docker | DeploymentEnvironment::Container
            ) {
                // Inside a container namespace no outside browser is ever
                // loopback, so the wizard is unreachable by construction and
                // first-run setup belongs to the deployment.
                CONTAINER_SETUP_PAGE.response_for(security, peer, headers, deployment)
            } else {
                // Native: the wizard exists and works, just not from here.
                COMPLETE_SETUP_ON_MACHINE_PAGE.response_for(security, peer, headers, deployment)
            };
        }
        // Machine's own browser, no credentials: the first-run wizard. No
        // session cookie — loopback earns trust by finishing setup, not by
        // arriving.
    }

    spa_entry_response(entry, trusted_peer, session_token, security)
}

// Whether a request is a browser's for a page to show, as its `Accept` says.
fn asks_for_a_page(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|range| range.split(';').next())
        .any(|range| range.trim().eq_ignore_ascii_case("text/html"))
}

fn spa_entry_response(
    entry: &SpaEntry<'_>,
    issue_legacy_session: bool,
    session_token: &str,
    security: &RuntimeSecurityConfig,
) -> Response {
    if let Some(index) = FrontendAssets::get("index.html") {
        let mime = mime_guess::from_path("index.html").first_or_octet_stream();
        let body = rewrite_index_html(&index.data, entry);
        let mut response = (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, mime.as_ref().to_string()),
                (header::CACHE_CONTROL, "private, no-cache".to_string()),
            ],
            body,
        )
            .into_response();
        if issue_legacy_session {
            let cookie = super::auth::session_cookie_value(session_token, security);
            if let Ok(value) = HeaderValue::from_str(&cookie) {
                response.headers_mut().append(header::SET_COOKIE, value);
            }
        }
        response
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

// Shared styling for the three static pages an untrusted, credential-less
// browser can land on. Kept as one constant rather than repeated per page so
// they cannot drift apart from each other.
const NOTICE_PAGE_STYLE: &str = r#"<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;
    background:#0a0e1a;color:#e2e8f0;display:flex;align-items:center;
    justify-content:center;min-height:100vh;padding:24px}
  .card{background:#111827;border:1px solid rgba(255,255,255,.08);
    border-radius:20px;padding:40px;width:100%;max-width:560px;
    box-shadow:0 20px 60px rgba(0,0,0,.4)}
  h1{font-size:1.5rem;font-weight:600;margin-bottom:8px;letter-spacing:-.02em}
  .subtitle{font-size:.8rem;color:#64748b;text-transform:uppercase;
    letter-spacing:.2em;margin-bottom:32px}
  p{font-size:.9rem;color:#94a3b8;line-height:1.6;margin-bottom:16px}
  p:last-child{margin-bottom:0}
  h2{font-size:.95rem;font-weight:600;color:#e2e8f0;margin:24px 0 8px}
  code{display:block;background:#0f172a;border:1px solid rgba(255,255,255,.08);
    border-radius:10px;padding:12px 14px;color:#e2e8f0;font-size:.8rem;
    line-height:1.6;overflow-x:auto;white-space:pre;margin-bottom:8px}
  .inline-code{background:#1e293b;padding:2px 6px;border-radius:4px;
    color:#e2e8f0;font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
</style>"#;

// Case (b): a container install with no provisioning. The wizard cannot be
// the answer here — inside a container namespace an outside browser arrives
// from the bridge or the gateway, never loopback — so the page names the two
// deployment-level ways in instead of showing a form nobody can submit.
//
// The login comes first because it admits every route into the container.
// Trusted networks are judged on the address Weaver sees inside its own
// namespace, which is the Docker network for another container and Docker's
// gateway for a published port — so a LAN range copied from the operator's
// router covers neither, and the page says which address it actually saw.
const CONTAINER_SETUP_PAGE: NoticePage = NoticePage {
    title: "Set up Weaver",
    subtitle: "First Run",
    body: r#"  <p>
    Weaver has not been set up yet. Inside a container no browser counts as
    the machine itself, so first-run setup happens in the deployment rather
    than on this page. Add one of these to the container's environment, then
    recreate the container &mdash; a restart alone keeps the old environment.
  </p>
  <h2>Bootstrap login</h2>
  <code>WEAVER_BOOTSTRAP_LOGIN_USERNAME=admin
WEAVER_BOOTSTRAP_LOGIN_PASSWORD=choose-a-password</code>
  <p>
    Creates the login on first start; sign in with it from anywhere that can
    reach this port. <span class="inline-code">WEAVER_BOOTSTRAP_LOGIN_PASSWORD_FILE</span>
    reads the password from a mounted file instead.
  </p>
  <h2>Trusted networks</h2>
  <code>WEAVER_TRUSTED_CIDRS=172.18.0.0/16</code>
  <p>
    Browsers arriving from these networks get full access without a login.
    Weaver judges the address it sees inside the container &mdash; another
    container's address on the Docker network, or Docker's gateway for traffic
    through a published port &mdash; not the address your browser has on your
    LAN. The line below shows what this browser looks like from here.
  </p>
  <p>
    Behind a reverse proxy, add
    <span class="inline-code">WEAVER_TRUSTED_PROXIES</span> with the proxy's
    address so the networks above are matched against the browser the proxy
    reports rather than against the proxy itself.
  </p>"#,
};

// Case (c): a native install reached from somewhere other than its own
// machine. The wizard works — it just refuses this peer on submit — so the
// page says where to run it rather than leaving a form that always 403s.
const COMPLETE_SETUP_ON_MACHINE_PAGE: NoticePage = NoticePage {
    title: "Set up Weaver",
    subtitle: "First Run",
    body: r#"  <p>
    Weaver has not been set up yet, and setup can only be completed from the
    machine it runs on.
  </p>
  <p>
    Open Weaver in a browser on that machine &mdash; or through an SSH
    port-forward to <span class="inline-code">127.0.0.1</span> &mdash; to run
    the first-run wizard.
  </p>"#,
};

// Case (d): a configured no-login install answering network-wide. Nothing is
// pending and nothing is broken — this browser is simply outside the policy
// the operator chose — so the page says so and names where to change it.
const BROWSER_ACCESS_RESTRICTED_PAGE: NoticePage = NoticePage {
    title: "Weaver",
    subtitle: "Browser Access Restricted",
    body: r#"  <p>
    This Weaver allows browser access only from its own machine or its trusted
    networks. API clients with keys are unaffected.
  </p>
  <p>
    To allow more browsers, adjust Browser access in Settings &rarr; Security
    from a trusted machine.
  </p>"#,
};

const SETUP_RECOVERY_REQUIRED_PAGE: NoticePage = NoticePage {
    title: "Weaver setup needs recovery",
    subtitle: "Setup Code Unavailable",
    body: r#"  <p>
    Weaver has no administrator account, but the one-time setup code is no
    longer available. The operator must restart Weaver with
    <code>WEAVER_RESET_LOGIN=1</code> to arm recovery, then use the new startup
    code or bootstrap credentials to create the account. Remove the reset
    override after recovery.
  </p>"#,
};

// One of the static pages an untrusted, credential-less browser can land on.
//
// Assembled at response time rather than stored as three finished constants
// only because [`NOTICE_PAGE_STYLE`] cannot be spliced into a `const` — these
// are cold paths (one page load for a visitor who is being turned away), and
// one shared style is worth more than three copies that drift.
struct NoticePage {
    title: &'static str,
    subtitle: &'static str,
    body: &'static str,
}

impl NoticePage {
    fn render(
        &self,
        security: &RuntimeSecurityConfig,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
        deployment: DeploymentEnvironment,
    ) -> String {
        let Self {
            title,
            subtitle,
            body,
        } = self;
        let peer_note = peer_note(security, peer, headers, deployment);
        format!(
            r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>{title}</title>
{NOTICE_PAGE_STYLE}
</head>
<body>
<div class="card">
  <h1>{title}</h1>
  <div class="subtitle">{subtitle}</div>
{body}
{peer_note}</div>
</body>
</html>"#
        )
    }

    fn response_for(
        &self,
        security: &RuntimeSecurityConfig,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
        deployment: DeploymentEnvironment,
    ) -> Response {
        html_page_response(self.render(security, peer, headers, deployment))
    }
}

// The one fact every notice page's reader is missing: the address Weaver
// judged. Trust is decided on this address and nothing else, so it is the
// value to put in `WEAVER_TRUSTED_CIDRS` or to recognise as a proxy or
// gateway. Canonicalised so a dual-stack listener shows `172.22.0.3`, not
// `::ffff:172.22.0.3`. An IP address renders as digits, dots, colons, and hex
// only, so it needs no HTML escaping.
//
// A request that arrived with forwarding headers from a peer Weaver was not
// told to trust gets a second line. That is the case where the judged address
// belongs to a proxy rather than to the reader, and it is otherwise
// indistinguishable from simply being outside the trust list — the operator
// would go on widening `WEAVER_TRUSTED_CIDRS` at an address that was never
// their browser's.
fn peer_note(
    security: &RuntimeSecurityConfig,
    peer: Option<SocketAddr>,
    headers: &HeaderMap,
    deployment: DeploymentEnvironment,
) -> String {
    let Some(judged) = security.resolve_client_ip(peer, headers) else {
        return String::new();
    };
    let mut note = format!(
        "  <p>This browser reaches Weaver from <span class=\"inline-code\">{judged}</span>.</p>\n"
    );
    if security.forwarding_headers_ignored(peer, headers) {
        note.push_str(&format!(
            "  <p>The request also carried forwarding headers, so \
<span class=\"inline-code\">{judged}</span> is most likely a proxy rather than this browser. \
List it in <span class=\"inline-code\">WEAVER_TRUSTED_PROXIES</span> for Weaver to judge the \
address the proxy reports instead.</p>\n"
        ));
    } else if matches!(
        deployment,
        DeploymentEnvironment::Docker | DeploymentEnvironment::Container
    ) {
        // Stated as a test the reader can run rather than as a claim, because
        // nothing in the request distinguishes the collapsed case from an
        // ordinary out-of-range browser: under Docker's userland proxy every
        // browser arrives as the same gateway address and no header records
        // which one it was. An operator who does not notice widens the trust
        // list at that address and admits everything that reaches the port.
        note.push_str(
            "  <p>If every browser you try reports this same address, it is the container's \
gateway rather than any of them, and no trusted network can tell them apart. Use host \
networking, or set <span class=\"inline-code\">userland-proxy</span> to false in the Docker \
daemon configuration, or put a reverse proxy in front and name it in \
<span class=\"inline-code\">WEAVER_TRUSTED_PROXIES</span>.</p>\n",
        );
    }
    note
}

fn html_page_response(html: impl Into<axum::body::Body>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8".to_string())],
        html.into(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_entry() -> SpaEntry<'static> {
        SpaEntry {
            base_url: "",
            appearance: WebAppearance::default(),
        }
    }

    async fn entry_page(
        path: &'static str,
        security: RuntimeSecurityConfig,
        peer: Option<SocketAddr>,
    ) -> Response {
        let auth_cache = LoginAuthCache::default();
        let session_token = super::super::SessionToken(Arc::new("browser-token".to_string()));
        static_handler(
            Uri::from_static(path),
            HeaderMap::new(),
            Extension(BaseUrl(Arc::new(String::new()))),
            Extension(AppearanceStore::default()),
            Extension(session_token),
            Extension(auth_cache),
            Extension(security),
            None,
            peer.map(|peer| Extension(ConnectInfo(peer))),
        )
        .await
        .into_response()
    }

    // The entry decision with the deployment supplied instead of detected, so
    // the native cases do not depend on whether the test suite itself happens
    // to be running inside a container.
    fn untrusted_entry(
        security: &RuntimeSecurityConfig,
        deployment: DeploymentEnvironment,
    ) -> Response {
        super::entry_response(
            &HeaderMap::new(),
            &default_entry(),
            "browser-token",
            &LoginAuthCache::default(),
            security,
            Some("192.168.1.20:49152".parse().unwrap()),
            deployment,
        )
    }

    fn entry_with_headers(
        security: &RuntimeSecurityConfig,
        peer: &str,
        header_pairs: &[(&str, &str)],
    ) -> Response {
        let mut headers = HeaderMap::new();
        for (name, value) in header_pairs {
            headers.append(
                header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.parse().unwrap(),
            );
        }
        super::entry_response(
            &headers,
            &default_entry(),
            "browser-token",
            &LoginAuthCache::default(),
            security,
            Some(peer.parse().unwrap()),
            DeploymentEnvironment::Docker,
        )
    }

    async fn body_text(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("entry page body is readable");
        String::from_utf8(bytes.to_vec()).expect("entry page body is UTF-8")
    }

    fn no_login_configured() -> RuntimeSecurityConfig {
        // What a completed no-login setup leaves behind: loopback trust, no
        // credentials, and a settled policy.
        let security = RuntimeSecurityConfig::default();
        security.apply_stored_trust(Some("no_login"), None);
        security
    }

    #[tokio::test]
    async fn a_fresh_install_still_serves_the_wizard_to_the_machines_own_browser() {
        // The trap in gating on `trusted_peer`: a fresh install trusts NOTHING
        // — the trust list is what the wizard writes — so loopback is not a
        // trusted peer, and turning it away here would break first run for
        // every native install while "fixing" the two remote loops.
        for deployment in [DeploymentEnvironment::Native, DeploymentEnvironment::Docker] {
            let security = RuntimeSecurityConfig::default();
            assert!(!security.is_trusted_peer(Some("127.0.0.1:49152".parse().unwrap())));

            let response = super::entry_response(
                &HeaderMap::new(),
                &default_entry(),
                "browser-token",
                &LoginAuthCache::default(),
                &security,
                Some("127.0.0.1:49152".parse().unwrap()),
                deployment,
            );

            assert_eq!(response.status(), StatusCode::OK, "{deployment:?}");
            // The SPA, not a notice page — and no session cookie, because
            // loopback earns trust by finishing setup, not by arriving.
            assert!(
                response.headers().get(header::SET_COOKIE).is_none(),
                "{deployment:?}"
            );
            let body = body_text(response).await;
            assert!(
                !body.contains("<title>Set up Weaver</title>"),
                "the machine's own browser must get the wizard SPA: {body}"
            );
        }
    }

    #[tokio::test]
    async fn an_unconfigured_native_install_tells_an_outside_browser_where_setup_runs() {
        // Not the SPA: the wizard endpoint enforces loopback-or-trusted on
        // submit, so serving the form here is a page that can only ever 403.
        let response = untrusted_entry(
            &RuntimeSecurityConfig::default(),
            DeploymentEnvironment::Native,
        );

        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::SET_COOKIE).is_none());
        let body = body_text(response).await;
        assert!(body.contains("<title>Set up Weaver</title>"), "{body}");
        assert!(body.contains("machine it runs on"), "{body}");
        assert!(body.contains("first-run wizard"), "{body}");
    }

    #[tokio::test]
    async fn an_unconfigured_container_install_names_the_provisioning_variables() {
        // Loop 2: inside a container namespace no outside browser is ever
        // loopback, so the wizard is uncompletable by construction and the
        // page has to point at the deployment instead.
        for deployment in [
            DeploymentEnvironment::Docker,
            DeploymentEnvironment::Container,
        ] {
            let response = untrusted_entry(&RuntimeSecurityConfig::default(), deployment);

            assert_eq!(response.status(), StatusCode::OK, "{deployment:?}");
            let body = body_text(response).await;
            assert!(body.contains("<title>Set up Weaver</title>"), "{body}");
            assert!(body.contains("WEAVER_TRUSTED_CIDRS"), "{body}");
            assert!(body.contains("WEAVER_BOOTSTRAP_LOGIN_USERNAME"), "{body}");
            assert!(body.contains("WEAVER_BOOTSTRAP_LOGIN_PASSWORD="), "{body}");
            assert!(
                body.contains("WEAVER_BOOTSTRAP_LOGIN_PASSWORD_FILE"),
                "{body}"
            );
            // The login admits every route into the container; the trusted
            // list only admits the addresses Weaver sees inside its own
            // namespace. The option that always works is offered first.
            let login_at = body.find("Bootstrap login").expect("login heading");
            let trust_at = body.find("Trusted networks").expect("trust heading");
            assert!(login_at < trust_at, "login must be offered first: {body}");
            // The address that trust is judged on, so the operator copies
            // the value Weaver saw rather than guessing at a LAN range.
            assert!(
                body.contains(
                    "reaches Weaver from <span class=\"inline-code\">192.168.1.20</span>"
                ),
                "{body}"
            );
        }
    }

    #[tokio::test]
    async fn a_notice_page_without_a_known_peer_omits_the_address_line() {
        let response = super::entry_response(
            &HeaderMap::new(),
            &default_entry(),
            "browser-token",
            &LoginAuthCache::default(),
            &RuntimeSecurityConfig::default(),
            None,
            DeploymentEnvironment::Docker,
        );

        assert_eq!(response.status(), StatusCode::OK);
        let body = body_text(response).await;
        assert!(body.contains("<title>Set up Weaver</title>"), "{body}");
        assert!(!body.contains("reaches Weaver from"), "{body}");
    }

    #[tokio::test]
    async fn a_dual_stack_peer_is_shown_in_its_canonical_form() {
        // What a `[::]` listener reports for an IPv4 client — the operator
        // must be handed `172.22.0.3`, the form a CIDR list wants.
        let response = super::entry_response(
            &HeaderMap::new(),
            &default_entry(),
            "browser-token",
            &LoginAuthCache::default(),
            &RuntimeSecurityConfig::default(),
            Some("[::ffff:172.22.0.3]:49152".parse().unwrap()),
            DeploymentEnvironment::Docker,
        );

        let body = body_text(response).await;
        assert!(
            body.contains("<span class=\"inline-code\">172.22.0.3</span>"),
            "{body}"
        );
        assert!(!body.contains("::ffff:"), "{body}");
    }

    #[tokio::test]
    async fn a_configured_no_login_install_turns_outside_browsers_away_without_a_wizard() {
        // Loop 1: this instance has no credentials and does not trust this
        // peer — the same shape as a fresh install — but the operator already
        // answered, so the wizard must never come back.
        for deployment in [DeploymentEnvironment::Native, DeploymentEnvironment::Docker] {
            let response = untrusted_entry(&no_login_configured(), deployment);

            assert_eq!(response.status(), StatusCode::OK, "{deployment:?}");
            let body = body_text(response).await;
            assert!(body.contains("<title>Weaver</title>"), "{body}");
            assert!(body.contains("only from its own machine"), "{body}");
            assert!(
                !body.contains("WEAVER_TRUSTED_CIDRS") && !body.contains("first-run wizard"),
                "a configured install must not describe setup: {body}"
            );
            // Turned away, but told from where — the address to add to the
            // trusted list, or to recognise as a proxy's or gateway's.
            assert!(body.contains("192.168.1.20"), "{body}");
        }
    }

    #[tokio::test]
    async fn a_signed_out_browser_gets_the_shell_once_a_login_exists() {
        // The shell draws the sign-in page itself, so a browser without a
        // valid login cookie gets it from anywhere — never a notice page and
        // never a trusted-network session cookie, which a login outranks.
        let auth_cache = LoginAuthCache::default();
        auth_cache.replace(Some(weaver_server_core::auth::CachedLoginAuth::new(
            "operator",
            "not-a-real-hash",
            &weaver_server_core::auth::SigningKeys::derive(
                &weaver_server_core::persistence::encryption::EncryptionKey::generate(),
            )
            .unwrap(),
        )));
        for authenticated in [false, true] {
            let security = RuntimeSecurityConfig::default();
            if authenticated {
                security.apply_stored_access_policy_revision(None, None, false);
            } else {
                security.apply_stored_trust(Some("login_required"), None);
            }
            security.set_trusted_cidrs(vec!["192.168.1.0/24".parse().unwrap()]);

            for peer in ["192.168.1.20:49152", "203.0.113.9:49152", "127.0.0.1:49152"] {
                let response = super::entry_response(
                    &HeaderMap::new(),
                    &default_entry(),
                    "browser-token",
                    &auth_cache,
                    &security,
                    Some(peer.parse().unwrap()),
                    DeploymentEnvironment::Native,
                );

                assert_eq!(response.status(), StatusCode::OK, "{peer}");
                assert!(
                    response.headers().get(header::SET_COOKIE).is_none(),
                    "{peer}"
                );
                let body = body_text(response).await;
                assert!(
                    !body.contains("Browser Access Restricted")
                        && !body.contains("<title>Set up Weaver</title>"),
                    "{peer} must get the shell, not a notice page: {body}"
                );
            }
        }
    }

    #[tokio::test]
    async fn configured_missing_credentials_stays_closed_without_explicit_reset() {
        // A configured, credential-less installation has the same shape as a
        // fresh one. It must still remain closed until startup explicitly
        // arms recovery with WEAVER_RESET_LOGIN.

        let security = RuntimeSecurityConfig::default();
        security.apply_stored_trust(Some("login_required"), None);
        assert!(security.security_configured());
        assert!(!security.is_trusted_peer(Some("127.0.0.1:49152".parse().unwrap())));

        let response = super::entry_response(
            &HeaderMap::new(),
            &default_entry(),
            "browser-token",
            &LoginAuthCache::default(),
            &security,
            Some("127.0.0.1:49152".parse().unwrap()),
            DeploymentEnvironment::Native,
        );

        assert_eq!(response.status(), StatusCode::OK);
        let body = body_text(response).await;
        assert!(body.contains("Browser Access Restricted"), "{body}");
        assert!(!body.contains("<title>Set up Weaver</title>"), "{body}");
    }

    // A download client that tries an address of another client's (qBittorrent's
    // old `/version/api`, `/query/torrents`) is told there is nothing there, as
    // that client tells it, and never reads Weaver's page as the answer.
    #[tokio::test]
    async fn a_program_asking_for_a_path_there_is_nothing_at_gets_no_page() {
        let security = RuntimeSecurityConfig::default();
        for path in ["/version/api", "/query/torrents", "/api/v2/torrents/info"] {
            let response = entry_page(path, security.clone(), None).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
        // A browser going to a page of the web is shown the web.
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("text/html,application/xhtml+xml;q=0.9,*/*;q=0.8"),
        );
        assert!(asks_for_a_page(&headers));
        headers.insert(header::ACCEPT, HeaderValue::from_static("*/*"));
        assert!(!asks_for_a_page(&headers));
    }

    #[tokio::test]
    async fn trusted_root_and_index_issue_peer_bound_browser_cookie() {
        let security = {
            let security = weaver_server_core::security::RuntimeSecurityConfig::default();
            security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
            security
        };
        let peer = "127.0.0.1:49152".parse().unwrap();

        for path in ["/", "/index.html"] {
            let response = entry_page(path, security.clone(), Some(peer)).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let cookie = response
                .headers()
                .get(header::SET_COOKIE)
                .and_then(|value| value.to_str().ok())
                .unwrap();
            assert!(cookie.starts_with("weaver_session=browser-token;"));
            assert!(cookie.contains("HttpOnly"));
            assert!(cookie.contains("SameSite=Strict"));
        }
    }

    // The deployment this was built for: Weaver in a container behind a
    // reverse proxy, where every socket peer is the proxy and a trusted CIDR
    // would otherwise never match anything.
    #[tokio::test]
    async fn a_configured_proxy_admits_the_browser_it_forwards_for() {
        let mut security = no_login_configured();
        security.set_trusted_cidrs(vec!["192.168.1.0/24".parse().unwrap()]);
        security.trusted_proxies = vec!["172.20.0.5/32".parse().unwrap()];

        let admitted = entry_with_headers(
            &security,
            "172.20.0.5:41000",
            &[("x-forwarded-for", "192.168.1.20")],
        );
        assert_eq!(admitted.status(), StatusCode::OK);
        let body = body_text(admitted).await;
        assert!(
            !body.contains("Browser Access Restricted"),
            "the browser behind the configured proxy must reach the app: {body}"
        );

        // The same proxy forwarding for an address outside the trust list is
        // still refused, so naming a proxy widens nothing on its own.
        let refused = entry_with_headers(
            &security,
            "172.20.0.5:41000",
            &[("x-forwarded-for", "203.0.113.9")],
        );
        let body = body_text(refused).await;
        assert!(body.contains("Browser Access Restricted"), "{body}");
        assert!(body.contains("203.0.113.9"), "{body}");
    }

    // The refusal an operator with an unconfigured proxy actually sees. It
    // has to say that the address shown is not their browser's, or they will
    // keep widening the trust list at a proxy that was never the client.
    #[tokio::test]
    async fn an_unconfigured_proxy_is_named_on_the_refusal_page() {
        let security = no_login_configured();

        let response = entry_with_headers(
            &security,
            "172.20.0.5:41000",
            &[("x-forwarded-for", "192.168.1.20")],
        );
        let body = body_text(response).await;
        assert!(body.contains("Browser Access Restricted"), "{body}");
        // Judged on the socket peer, because nothing said to believe the header.
        assert!(body.contains("172.20.0.5"), "{body}");
        assert!(!body.contains("192.168.1.20"), "{body}");
        assert!(body.contains("WEAVER_TRUSTED_PROXIES"), "{body}");

        // A native install has no gateway to collapse behind and no headers
        // to explain, so it gets the address line and nothing else.
        let direct = untrusted_entry(&security, DeploymentEnvironment::Native);
        let body = body_text(direct).await;
        assert!(body.contains("192.168.1.20"), "{body}");
        assert!(!body.contains("WEAVER_TRUSTED_PROXIES"), "{body}");
    }

    // Under Docker's userland proxy every browser arrives as the bridge
    // gateway with no header naming it, so the refusal page cannot say which
    // browser this is — only how to find out, before the operator trusts an
    // address that is really every address.
    #[tokio::test]
    async fn a_container_refusal_names_the_collapsed_source_case() {
        let response = untrusted_entry(&no_login_configured(), DeploymentEnvironment::Docker);
        let body = body_text(response).await;

        assert!(body.contains("Browser Access Restricted"), "{body}");
        assert!(body.contains("every browser you try"), "{body}");
        assert!(body.contains("userland-proxy"), "{body}");
    }

    #[tokio::test]
    async fn browser_shell_serves_saved_appearance_at_the_base_url_after_restart() {
        use axum::{Router, body::Body, http::Request, routing::get};
        use tower::ServiceExt;
        use weaver_server_core::Database;
        use weaver_server_core::settings::persistence::SettingsPersistenceQueries;

        let dir = tempfile::tempdir().unwrap();
        let database_path = dir.path().join("weaver.db");
        let fresh = {
            let db = Database::open(&database_path).unwrap();
            let fresh = AppearanceStore::load(&db).unwrap();
            db.set_setting(
                "web.appearance.v1",
                r#"{"palette":"AMBER","mode":"DARK","accent":"ROSE"}"#,
            )
            .unwrap();
            fresh
        };
        let reloaded = {
            let db = Database::open(&database_path).unwrap();
            AppearanceStore::load(&db).unwrap()
        };

        for (appearance, palette, mode, accent) in [
            (fresh, "WEAVER", "SYSTEM", ""),
            (reloaded, "AMBER", "DARK", "ROSE"),
        ] {
            let peer: SocketAddr = "127.0.0.1:49152".parse().unwrap();
            let token = super::super::SessionToken(Arc::new("browser-token".into()));
            let router = Router::new().nest(
                "/weaver",
                Router::new()
                    .route("/", get(static_handler))
                    .fallback(get(static_handler))
                    .layer(Extension(BaseUrl(Arc::new("/weaver".into()))))
                    .layer(Extension(appearance))
                    .layer(Extension(token))
                    .layer(Extension(LoginAuthCache::default()))
                    .layer(Extension(RuntimeSecurityConfig::default()))
                    .layer(Extension(ConnectInfo(peer))),
            );

            for path in ["/weaver", "/weaver/index.html"] {
                let request = Request::builder().uri(path).body(Body::empty()).unwrap();
                let response = router.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK, "{path}");
                let body = body_text(response).await;
                let root = body
                    .split_once("<html ")
                    .and_then(|(_, html)| html.split_once('>'))
                    .expect("browser shell should include an html element")
                    .0;
                assert!(
                    root.contains(&format!(r#"data-palette="{palette}""#)),
                    "{path}: {root}"
                );
                assert!(
                    root.contains(&format!(r#"data-mode="{mode}""#)),
                    "{path}: {root}"
                );
                assert!(
                    root.contains(&format!(r#"data-accent="{accent}""#)),
                    "{path}: {root}"
                );
                assert!(body.contains(r#"<base href="/weaver/" />"#), "{path}");
                assert!(
                    body.contains(r#"window.__WEAVER_BASE__="/weaver""#),
                    "{path}"
                );
            }
        }
    }

    #[test]
    fn built_assets_are_found_past_their_content_hash() {
        let animated = "assets/shuttle-160-9398Fbjh.webp";
        let still = "assets/still-160-pyvsuBYP.webp";
        assert!(is_built_asset(animated, "shuttle-160", "webp"));
        assert!(!is_built_asset(still, "shuttle-160", "webp"));
        assert!(is_built_asset(still, "still-160", "webp"));
        assert!(!is_built_asset(
            "assets/shuttle-160-9398Fbjh.webp.br",
            "shuttle-160",
            "webp"
        ));
        assert!(!is_built_asset(
            "assets/shuttle-160-white-9398Fbjh.webp",
            "shuttle-160",
            "webp"
        ));
    }

    fn accepting(value: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(value));
        headers
    }

    #[test]
    fn brotli_is_sent_unless_gzip_is_rated_above_it_or_neither_is_taken() {
        for (accept, encoding) in [
            ("br", AssetEncoding::Brotli),
            ("gzip, deflate, br", AssetEncoding::Brotli),
            ("gzip, deflate, br, zstd", AssetEncoding::Brotli),
            ("*", AssetEncoding::Brotli),
            ("BR;q=0.5, gzip;q=0.5", AssetEncoding::Brotli),
            ("gzip, deflate", AssetEncoding::Gzip),
            ("br;q=0.2, gzip;q=0.8", AssetEncoding::Gzip),
            ("br;q=0, *;q=0.5", AssetEncoding::Gzip),
            ("deflate", AssetEncoding::Identity),
            ("identity", AssetEncoding::Identity),
            ("br;q=0, gzip;q=0", AssetEncoding::Identity),
            ("br;q=7, gzip;q=x", AssetEncoding::Identity),
            ("", AssetEncoding::Identity),
        ] {
            assert_eq!(preferred_encoding(&accepting(accept)), encoding, "{accept}");
        }
        assert_eq!(
            preferred_encoding(&HeaderMap::new()),
            AssetEncoding::Identity
        );
    }

    #[test]
    fn the_gzip_form_made_from_a_brotli_copy_holds_the_same_asset() {
        let plain = b"export const queue = [];\n".repeat(400);
        let mut brotli = Vec::new();
        brotli::CompressorWriter::new(&mut brotli, 4096, 5, 22)
            .write_all(&plain)
            .unwrap();
        assert_eq!(brotli_decoded(&brotli).unwrap(), plain);

        let gzip = gzip_from_brotli(&brotli).unwrap();
        let mut read = Vec::new();
        flate2::read::GzDecoder::new(gzip.as_slice())
            .read_to_end(&mut read)
            .unwrap();
        assert_eq!(read, plain);

        assert_eq!(
            gzip_from_brotli(b"not a brotli stream"),
            Err(AssetCopyError::Decode)
        );
    }

    async fn asset(path: &str, headers: &HeaderMap) -> (Option<String>, Vec<u8>) {
        let response = asset_response(path, headers).await.expect(path);
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_eq!(response.headers()[header::VARY], "accept-encoding");
        let encoding = response
            .headers()
            .get(header::CONTENT_ENCODING)
            .map(|value| value.to_str().unwrap().to_string());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (encoding, body.to_vec())
    }

    // Reads the web build beside this crate, as the binary embeds it.
    #[tokio::test]
    async fn a_text_asset_is_embedded_as_brotli_alone_and_sent_in_the_form_asked_for() {
        let embedded: Vec<String> = FrontendAssets::iter()
            .map(|path| path.into_owned())
            .collect();
        for path in &embedded {
            assert!(
                !path.ends_with(".gz")
                    && !["js", "css", "svg", "webmanifest", "json"]
                        .iter()
                        .any(|extension| path.ends_with(&format!(".{extension}"))),
                "{path} is embedded besides its Brotli copy"
            );
        }
        for name in ["sw.js", "manifest.webmanifest"] {
            assert!(
                embedded.iter().any(|path| path == &format!("{name}.br")),
                "the web build wrote no Brotli copy of {name}"
            );
        }
        let path = embedded
            .iter()
            .filter_map(|path| path.strip_suffix(".br"))
            .find(|path| path.starts_with("assets/") && path.ends_with(".js"))
            .expect("the web build holds a script");
        let stored = FrontendAssets::get(&format!("{path}.br")).unwrap().data;
        let plain = brotli_decoded(&stored).unwrap();

        let (encoding, body) = asset(path, &accepting("gzip, deflate, br")).await;
        assert_eq!(encoding.as_deref(), Some("br"));
        assert_eq!(body.as_slice(), &stored[..]);

        for _ in 0..2 {
            let (encoding, body) = asset(path, &accepting("gzip, deflate")).await;
            assert_eq!(encoding.as_deref(), Some("gzip"));
            let mut read = Vec::new();
            flate2::read::GzDecoder::new(body.as_slice())
                .read_to_end(&mut read)
                .unwrap();
            assert_eq!(read, plain);
        }

        let (encoding, body) = asset(path, &HeaderMap::new()).await;
        assert_eq!(encoding, None);
        assert_eq!(body, plain);

        assert!(
            asset_response("assets/absent.js", &HeaderMap::new())
                .await
                .is_none()
        );
    }
}
