// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// HTTP request counters and latency, keyed by **route template**.
//
// Raw request paths are never used as a label: `/api/jobs/{job_id}/nzb` would
// otherwise mint one time series per job and blow the exporter's cardinality
// open. Every request is classified into a small closed set of templates, and
// anything unrecognised lands in `other`.
//
// Storage is a fixed array of atomics indexed by that route enum, so the
// middleware never allocates, never locks and never hashes.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;

use weaver_server_core::closed_words::closed_words;
use weaver_server_core::operations::instrumentation::{
    AtomicHistogram, HTTP_REQUEST_DURATION_BOUNDS, HttpMetricsSnapshot, HttpRequestCount,
};

// Route templates the exporter reports. Closed set by design.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RouteLabel {
    Graphql,
    GraphqlWs,
    Mcp,
    JsonRpc,
    XmlRpc,
    Metrics,
    JobNzb,
    JobOutputFile,
    Backup,
    TorrentImport,
    Login,
    Logout,
    AuthStatus,
    OidcStart,
    OidcCallback,
    OidcBackChannelLogout,
    PasskeyStart,
    PasskeyFinish,
    OauthMetadata,
    OauthRegister,
    OauthDecision,
    OauthToken,
    OauthRevoke,
    Static,
    Other,
    SabnzbdApi,
}

impl RouteLabel {
    pub(crate) const ALL: [Self; 26] = [
        Self::Graphql,
        Self::GraphqlWs,
        Self::Mcp,
        Self::JsonRpc,
        Self::XmlRpc,
        Self::Metrics,
        Self::JobNzb,
        Self::JobOutputFile,
        Self::Backup,
        Self::TorrentImport,
        Self::Login,
        Self::Logout,
        Self::AuthStatus,
        Self::OidcStart,
        Self::OidcCallback,
        Self::OidcBackChannelLogout,
        Self::PasskeyStart,
        Self::PasskeyFinish,
        Self::OauthMetadata,
        Self::OauthRegister,
        Self::OauthDecision,
        Self::OauthToken,
        Self::OauthRevoke,
        Self::Static,
        Self::Other,
        Self::SabnzbdApi,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Graphql => "/graphql",
            Self::GraphqlWs => "/graphql/ws",
            Self::Mcp => "/mcp",
            Self::JsonRpc => "/jsonrpc",
            Self::XmlRpc => "/xmlrpc",
            Self::Metrics => "/metrics",
            Self::JobNzb => "/api/jobs/{job_id}/nzb",
            Self::JobOutputFile => "/api/jobs/{job_id}/output-file",
            Self::Backup => "/api/backup/*",
            Self::TorrentImport => "/api/import/qbittorrent/*",
            Self::Login => "/api/login",
            Self::Logout => "/api/logout",
            Self::AuthStatus => "/api/auth/status",
            Self::OidcStart => "/auth/oidc/start",
            Self::OidcCallback => "/auth/oidc/callback",
            Self::OidcBackChannelLogout => "/auth/oidc/backchannel-logout",
            Self::PasskeyStart => "/api/auth/passkey/start",
            Self::PasskeyFinish => "/api/auth/passkey/finish",
            Self::OauthMetadata => super::oauth::METADATA_PATH,
            Self::OauthRegister => "/oauth/register",
            Self::OauthDecision => "/oauth/authorize/decision",
            Self::OauthToken => "/oauth/token",
            Self::OauthRevoke => "/oauth/revoke",
            Self::Static => "static",
            Self::Other => "other",
            Self::SabnzbdApi => "/sabnzbd/api",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Graphql => 0,
            Self::GraphqlWs => 1,
            Self::Mcp => 2,
            Self::JsonRpc => 3,
            Self::XmlRpc => 4,
            Self::Metrics => 5,
            Self::JobNzb => 6,
            Self::JobOutputFile => 7,
            Self::Backup => 8,
            Self::TorrentImport => 9,
            Self::Login => 10,
            Self::Logout => 11,
            Self::AuthStatus => 12,
            Self::OidcStart => 13,
            Self::OidcCallback => 14,
            Self::OidcBackChannelLogout => 15,
            Self::PasskeyStart => 16,
            Self::PasskeyFinish => 17,
            Self::OauthMetadata => 18,
            Self::OauthRegister => 19,
            Self::OauthDecision => 20,
            Self::OauthToken => 21,
            Self::OauthRevoke => 22,
            Self::Static => 23,
            Self::Other => 24,
            Self::SabnzbdApi => 25,
        }
    }

    // Classify a request path into a template.
    //
    // `base_url` is stripped first so a deployment served under a prefix
    // produces the same labels as one served at the root. Job-scoped paths are
    // matched structurally so the job id never reaches a label.
    pub(crate) fn classify(path: &str, base_url: &str) -> Self {
        // The one path that names the base URL last.
        if path.strip_prefix(super::oauth::METADATA_PATH) == Some(base_url) {
            return Self::OauthMetadata;
        }
        let path = if !base_url.is_empty() {
            path.trim_prefix(base_url)
        } else {
            path
        };
        let path = if path.is_empty() { "/" } else { path };

        match path {
            "/graphql" => return Self::Graphql,
            "/graphql/ws" => return Self::GraphqlWs,
            "/mcp" => return Self::Mcp,
            "/jsonrpc" => return Self::JsonRpc,
            "/xmlrpc" => return Self::XmlRpc,
            "/metrics" => return Self::Metrics,
            // One facade at two paths.
            "/api" | "/sabnzbd/api" => return Self::SabnzbdApi,
            "/api/login" => return Self::Login,
            "/api/logout" => return Self::Logout,
            "/api/auth/status" => return Self::AuthStatus,
            "/auth/oidc/start" => return Self::OidcStart,
            "/auth/oidc/callback" => return Self::OidcCallback,
            "/auth/oidc/backchannel-logout" => return Self::OidcBackChannelLogout,
            "/api/auth/passkey/start" => return Self::PasskeyStart,
            "/api/auth/passkey/finish" => return Self::PasskeyFinish,
            "/oauth/register" => return Self::OauthRegister,
            "/oauth/authorize/decision" => return Self::OauthDecision,
            "/oauth/token" => return Self::OauthToken,
            "/oauth/revoke" => return Self::OauthRevoke,
            "/healthz" | "/readyz" | "/i2p/proxy.pac" => return Self::Other,
            _ => {}
        }
        if let Some(label) = Self::classify_nzbget_rpc(path) {
            return label;
        }

        if path.starts_with("/api/backup") {
            return Self::Backup;
        }
        if path.starts_with("/api/import/qbittorrent/") {
            return Self::TorrentImport;
        }
        if let Some(rest) = path.strip_prefix("/api/jobs/") {
            // ".../{job_id}/<leaf>" — the id segment is discarded, never labelled.
            if let Some((_id, leaf)) = rest.split_once('/') {
                return match leaf {
                    "nzb" => Self::JobNzb,
                    "output-file" => Self::JobOutputFile,
                    _ => Self::Other,
                };
            }
            return Self::Other;
        }
        if path.starts_with("/api/") || path.starts_with("/i2p/icon/") {
            return Self::Other;
        }
        // Everything else is served by the SPA asset fallback.
        Self::Static
    }
}

impl RouteLabel {
    // The NZBGet-compatible endpoints also answer with a trailing slash, with
    // credentials in a leading path segment (`/<user>:<pass>/jsonrpc`) and,
    // for JSON-RPC, with the method as a trailing segment. None of those
    // segments may reach a label.
    fn classify_nzbget_rpc(path: &str) -> Option<Self> {
        let mut segments = path.trim_start_matches('/').split('/');
        let mut rpc = segments.next()?;
        if rpc.contains(':') {
            rpc = segments.next()?;
        }
        let label = match rpc {
            "jsonrpc" => Self::JsonRpc,
            "xmlrpc" => Self::XmlRpc,
            _ => return None,
        };
        let rest = segments.collect::<Vec<_>>();
        match rest.as_slice() {
            [] | [""] => Some(label),
            [method] | [method, ""] if label == Self::JsonRpc && !method.is_empty() => Some(label),
            _ => None,
        }
    }
}

// HTTP methods that get their own label. Anything else is folded into `other`
// so a scanner probing exotic verbs cannot mint series.
closed_words! {
    MethodLabel {
        Get => "GET",
        Post => "POST",
        Put => "PUT",
        Delete => "DELETE",
        Head => "HEAD",
        Options => "OPTIONS",
        Other => "other",
    }
}

impl MethodLabel {
    fn of(method: &str) -> Self {
        Self::parse(method).unwrap_or(Self::Other)
    }

    const fn index(self) -> usize {
        self as usize
    }
}

// Status codes reported exactly. This is the closed set weaver's own handlers
// and middleware produce (plus the class boundaries); anything outside it
// collapses onto its class boundary (`200`, `300`, `400`, `500`) so a scanner
// cannot mint series, while the codes an operator actually alerts on — 401/403
// auth, 404, 413 body limit, 421 Host allowlist, 429, 503 RPC gate — stay
// distinguishable.
const STATUS_CODES: [u16; 23] = [
    101, 200, 201, 204, 206, 300, 301, 302, 304, 400, 401, 403, 404, 405, 408, 413, 415, 421, 429,
    500, 501, 502, 503,
];
const STATUS_SLOTS: usize = STATUS_CODES.len();

// Map a status code onto its slot: exact when it is in [`STATUS_CODES`],
// otherwise the class boundary (`101` stands in for every 1xx, since the
// GraphQL websocket upgrade is the only informational response weaver sends).
fn status_slot(status: u16) -> usize {
    if let Some(slot) = STATUS_CODES.iter().position(|code| *code == status) {
        return slot;
    }
    let boundary = match status {
        100..=199 => 101,
        200..=299 => 200,
        300..=399 => 300,
        400..=499 => 400,
        _ => 500,
    };
    STATUS_CODES
        .iter()
        .position(|code| *code == boundary)
        .expect("class boundaries are members of STATUS_CODES")
}

fn status_label(slot: usize) -> u16 {
    STATUS_CODES.get(slot).copied().unwrap_or(500)
}

// Fixed-size HTTP counters. One instance lives for the process.
//
// Not a per-segment path, but written on every request, so it is built to the
// same standard: array indexing plus `Relaxed` `fetch_add`s, no allocation and
// no lock on the request path.
#[derive(Debug)]
pub(crate) struct HttpMetrics {
    // `[route][method][status_slot]`.
    requests: Vec<AtomicU64>,
    duration: Vec<AtomicHistogram>,
}

impl Default for HttpMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpMetrics {
    const METHOD_SLOTS: usize = MethodLabel::ALL.len();

    pub(crate) fn new() -> Self {
        let cells = RouteLabel::ALL.len() * Self::METHOD_SLOTS * STATUS_SLOTS;
        Self {
            requests: (0..cells).map(|_| AtomicU64::new(0)).collect(),
            duration: RouteLabel::ALL
                .iter()
                .map(|_| AtomicHistogram::new(HTTP_REQUEST_DURATION_BOUNDS))
                .collect(),
        }
    }

    const fn cell(route: usize, method: usize, status: usize) -> usize {
        (route * Self::METHOD_SLOTS + method) * STATUS_SLOTS + status
    }

    // Record one completed request. Array indexing plus `Relaxed` adds.
    pub(crate) fn record(
        &self,
        route: RouteLabel,
        method: MethodLabel,
        status: u16,
        elapsed: std::time::Duration,
    ) {
        let cell = Self::cell(route.index(), method.index(), status_slot(status));
        self.requests[cell].fetch_add(1, Ordering::Relaxed);
        self.duration[route.index()].observe(elapsed);
    }

    // Copy the counters out. Scrape-time only; allocates. Cells that have
    // never been hit are omitted, but every route keeps a duration series so
    // the histogram families pre-exist.
    pub(crate) fn snapshot(&self) -> HttpMetricsSnapshot {
        let mut requests = Vec::new();
        for route in RouteLabel::ALL {
            for method in MethodLabel::ALL {
                for status in 0..STATUS_SLOTS {
                    let count = self.requests[Self::cell(route.index(), method.index(), status)]
                        .load(Ordering::Relaxed);
                    if count == 0 {
                        continue;
                    }
                    requests.push(HttpRequestCount {
                        route: route.as_str(),
                        method: method.as_str(),
                        status: status_label(status),
                        count,
                    });
                }
            }
        }
        HttpMetricsSnapshot {
            requests,
            duration: RouteLabel::ALL
                .iter()
                .map(|route| (route.as_str(), self.duration[route.index()].snapshot()))
                .collect(),
        }
    }
}

// Shared handle installed as an axum extension and read by the exporter.
#[derive(Clone, Debug)]
pub(crate) struct HttpMetricsHandle {
    metrics: Arc<HttpMetrics>,
    base_url: Arc<String>,
}

impl HttpMetricsHandle {
    pub(crate) fn new(base_url: String) -> Self {
        Self {
            metrics: Arc::new(HttpMetrics::new()),
            base_url: Arc::new(base_url),
        }
    }

    pub(crate) fn snapshot(&self) -> HttpMetricsSnapshot {
        self.metrics.snapshot()
    }
}

// Axum middleware recording one observation per request.
//
// `/metrics` is skipped: counting the scrape in the numbers the scrape returns
// makes every rate self-referential and tells an operator nothing.
pub(crate) async fn track_requests(
    handle: HttpMetricsHandle,
    request: Request,
    next: Next,
) -> Response {
    let route = RouteLabel::classify(request.uri().path(), &handle.base_url);
    if route == RouteLabel::Metrics {
        return next.run(request).await;
    }
    let method = request.method().clone();
    let started = Instant::now();
    let response = next.run(request).await;
    handle.metrics.record(
        route,
        MethodLabel::of(method.as_str()),
        response.status().as_u16(),
        started.elapsed(),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_routes_classify_to_their_template() {
        assert_eq!(RouteLabel::classify("/graphql", ""), RouteLabel::Graphql);
        assert_eq!(
            RouteLabel::classify("/graphql/ws", ""),
            RouteLabel::GraphqlWs
        );
        assert_eq!(RouteLabel::classify("/mcp", ""), RouteLabel::Mcp);
        assert_eq!(
            RouteLabel::classify("/weaver/mcp", "/weaver"),
            RouteLabel::Mcp
        );
        assert_eq!(RouteLabel::classify("/jsonrpc", ""), RouteLabel::JsonRpc);
        assert_eq!(RouteLabel::classify("/xmlrpc", ""), RouteLabel::XmlRpc);
        assert_eq!(RouteLabel::classify("/metrics", ""), RouteLabel::Metrics);
        assert_eq!(RouteLabel::classify("/api/login", ""), RouteLabel::Login);
        assert_eq!(
            RouteLabel::classify("/api/backup/export", ""),
            RouteLabel::Backup
        );
        assert_eq!(
            RouteLabel::classify("/weaver/api/import/qbittorrent/torrent", "/weaver"),
            RouteLabel::TorrentImport
        );
        assert_eq!(
            RouteLabel::classify("/weaver/i2p/icon/a.i2p", "/weaver"),
            RouteLabel::Other
        );
    }

    #[tokio::test]
    async fn the_sabnzbd_api_is_one_label_at_both_paths_and_never_shows_its_key() {
        use tower::ServiceExt as _;

        for base_url in ["", "/weaver"] {
            let handle = HttpMetricsHandle::new(base_url.to_owned());
            let tracked = handle.clone();
            let app = axum::Router::new().fallback(|| async { "answered" }).layer(
                axum::middleware::from_fn(move |request, next| {
                    track_requests(tracked.clone(), request, next)
                }),
            );
            for path in ["/api", "/sabnzbd/api"] {
                let path = format!("{base_url}{path}");
                assert_eq!(
                    RouteLabel::classify(&path, base_url),
                    RouteLabel::SabnzbdApi,
                    "{path}"
                );
                let request = Request::builder()
                    .uri(format!("{path}?mode=queue&apikey=secret-key"))
                    .body(axum::body::Body::empty())
                    .unwrap();
                app.clone().oneshot(request).await.unwrap();
            }
            let requests = handle.snapshot().requests;
            assert_eq!(requests.len(), 1, "{requests:?}");
            assert_eq!(requests[0].route, "/sabnzbd/api");
            assert_eq!(requests[0].count, 2);
        }
        // Only the exact paths are the facade's.
        assert_eq!(RouteLabel::classify("/api/", ""), RouteLabel::Other);
        assert_eq!(
            RouteLabel::classify("/sabnzbd/api/secret-key", ""),
            RouteLabel::Static
        );
    }

    #[test]
    fn job_ids_never_reach_a_label() {
        assert_eq!(
            RouteLabel::classify("/api/jobs/10184/nzb", ""),
            RouteLabel::JobNzb
        );
        assert_eq!(
            RouteLabel::classify("/api/jobs/99999999/output-file", ""),
            RouteLabel::JobOutputFile
        );
        // Two different ids must not produce two labels.
        assert_eq!(
            RouteLabel::classify("/api/jobs/1/nzb", "").as_str(),
            RouteLabel::classify("/api/jobs/2/nzb", "").as_str()
        );
        assert!(!RouteLabel::JobNzb.as_str().contains("10184"));
    }

    #[test]
    fn unknown_paths_fall_back_without_minting_series() {
        assert_eq!(RouteLabel::classify("/api/unknown", ""), RouteLabel::Other);
        assert_eq!(RouteLabel::classify("/api/jobs/5", ""), RouteLabel::Other);
        assert_eq!(RouteLabel::classify("/healthz", ""), RouteLabel::Other);
        assert_eq!(
            RouteLabel::classify("/assets/index-abc123.js", ""),
            RouteLabel::Static
        );
        assert_eq!(RouteLabel::classify("/", ""), RouteLabel::Static);
    }

    #[test]
    fn nzbget_rpc_variants_never_put_credentials_or_methods_in_a_label() {
        for (path, label) in [
            ("/jsonrpc/", RouteLabel::JsonRpc),
            ("/xmlrpc/", RouteLabel::XmlRpc),
            ("/arr:secret-key/jsonrpc", RouteLabel::JsonRpc),
            ("/arr:secret-key/jsonrpc/", RouteLabel::JsonRpc),
            ("/arr:secret-key/xmlrpc", RouteLabel::XmlRpc),
            ("/jsonrpc/status", RouteLabel::JsonRpc),
            ("/arr:secret-key/jsonrpc/history", RouteLabel::JsonRpc),
        ] {
            let classified = RouteLabel::classify(path, "");
            assert_eq!(classified, label, "{path}");
            assert!(!classified.as_str().contains("secret"), "{path}");
            assert!(!classified.as_str().contains("status"), "{path}");
        }
        assert_eq!(
            RouteLabel::classify("/weaver/arr:secret-key/jsonrpc", "/weaver"),
            RouteLabel::JsonRpc
        );
        assert_eq!(
            RouteLabel::classify("/assets/jsonrpc", ""),
            RouteLabel::Static
        );
        assert_eq!(
            RouteLabel::classify("/xmlrpc/status", ""),
            RouteLabel::Static
        );
    }

    #[test]
    fn a_base_url_prefix_is_stripped_before_classification() {
        assert_eq!(
            RouteLabel::classify("/weaver/graphql", "/weaver"),
            RouteLabel::Graphql
        );
        assert_eq!(
            RouteLabel::classify("/weaver/api/jobs/7/nzb", "/weaver"),
            RouteLabel::JobNzb
        );
        assert_eq!(
            RouteLabel::classify("/weaver", "/weaver"),
            RouteLabel::Static
        );
        for base_url in ["", "/weaver"] {
            assert_eq!(
                RouteLabel::classify(
                    &format!("/.well-known/oauth-authorization-server{base_url}"),
                    base_url
                ),
                RouteLabel::OauthMetadata
            );
        }
    }

    #[test]
    fn recorded_requests_land_in_their_own_cell() {
        let metrics = HttpMetrics::new();
        metrics.record(
            RouteLabel::Graphql,
            MethodLabel::Post,
            200,
            std::time::Duration::from_millis(12),
        );
        metrics.record(
            RouteLabel::Graphql,
            MethodLabel::Post,
            200,
            std::time::Duration::from_millis(8),
        );
        metrics.record(
            RouteLabel::Login,
            MethodLabel::Post,
            401,
            std::time::Duration::from_millis(3),
        );

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.requests.len(), 2, "only touched cells are emitted");
        let graphql = snapshot
            .requests
            .iter()
            .find(|row| row.route == "/graphql")
            .expect("graphql row");
        assert_eq!(graphql.method, "POST");
        assert_eq!(graphql.status, 200);
        assert_eq!(graphql.count, 2);

        let login = snapshot
            .requests
            .iter()
            .find(|row| row.route == "/api/login")
            .expect("login row");
        assert_eq!(login.status, 401);
        assert_eq!(login.count, 1);

        assert_eq!(snapshot.duration.len(), RouteLabel::ALL.len());
        let graphql_duration = snapshot
            .duration
            .iter()
            .find(|(route, _)| *route == "/graphql")
            .expect("graphql duration");
        assert_eq!(graphql_duration.1.count, 2);
    }

    #[test]
    fn exotic_methods_and_statuses_collapse_instead_of_expanding() {
        let metrics = HttpMetrics::new();
        metrics.record(
            RouteLabel::Other,
            MethodLabel::of("PROPFIND"),
            418,
            std::time::Duration::from_millis(1),
        );
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.requests.len(), 1);
        assert_eq!(snapshot.requests[0].method, "other");
        assert_eq!(snapshot.requests[0].status, 400, "418 collapses onto 4xx");
    }

    #[test]
    fn operationally_relevant_statuses_keep_their_exact_code() {
        let metrics = HttpMetrics::new();
        for status in [421u16, 413, 503, 401, 404, 304] {
            metrics.record(
                RouteLabel::JsonRpc,
                MethodLabel::Post,
                status,
                std::time::Duration::from_millis(1),
            );
        }
        let snapshot = metrics.snapshot();
        let mut seen: Vec<u16> = snapshot.requests.iter().map(|row| row.status).collect();
        seen.sort_unstable();
        assert_eq!(seen, vec![304, 401, 404, 413, 421, 503]);
        // Unknown codes land on their class boundary, never on a neighbour.
        assert_eq!(status_label(status_slot(599)), 500);
        assert_eq!(status_label(status_slot(299)), 200);
        assert_eq!(status_label(status_slot(101)), 101, "websocket upgrade");
        assert_eq!(status_label(status_slot(103)), 101);
    }
}
