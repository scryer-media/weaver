// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use weaver_server_core::settings::queries::SettingsQueries;

use axum::Router;
use axum::extract::{Extension, Request};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use tower_http::limit::RequestBodyLimitLayer;

use weaver_server_core::auth::generate_api_key;
use weaver_server_core::auth::repository::{SETUP_PENDING_SETTING_KEY, SetupPending};
use weaver_server_core::security::{HttpAuthority, RuntimeSecurityConfig};

use super::setup_code::FirstSetup;

pub(super) const NZBGET_RPC_BODY_LIMIT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HostRejection {
    BadRequest,
}

// The single authority the `Host` header names, if it carries one. More than
// one header, or one that is not an authority, is a malformed request.
pub(super) fn host_header_authority(
    headers: &axum::http::HeaderMap,
) -> Result<Option<HttpAuthority>, HostRejection> {
    let mut host_values = headers.get_all(header::HOST).iter();
    let host_authority = host_values
        .next()
        .map(|value| {
            value
                .to_str()
                .map_err(|_| HostRejection::BadRequest)
                .and_then(|value| {
                    HttpAuthority::parse(value).map_err(|_| HostRejection::BadRequest)
                })
        })
        .transpose()?;
    if host_values.next().is_some() {
        return Err(HostRejection::BadRequest);
    }
    Ok(host_authority)
}

fn request_authority(req: &Request) -> Result<HttpAuthority, HostRejection> {
    let uri_authority = req
        .uri()
        .authority()
        .map(|authority| HttpAuthority::parse(authority.as_str()))
        .transpose()
        .map_err(|_| HostRejection::BadRequest)?;

    let host_authority = host_header_authority(req.headers())?;

    match (uri_authority, host_authority) {
        (Some(uri), Some(host)) if !uri.matches(&host) => Err(HostRejection::BadRequest),
        (Some(authority), _) | (_, Some(authority)) => Ok(authority),
        (None, None) => Err(HostRejection::BadRequest),
    }
}

async fn enforce_http_host(security: &RuntimeSecurityConfig, req: Request, next: Next) -> Response {
    match request_authority(&req) {
        Ok(authority) if security.is_http_authority_allowed(&authority) => next.run(req).await,
        Ok(_) => (
            StatusCode::MISDIRECTED_REQUEST,
            "request Host is not allowed",
        )
            .into_response(),
        Err(HostRejection::BadRequest) => {
            (StatusCode::BAD_REQUEST, "invalid Host header").into_response()
        }
    }
}

pub(super) fn build_backup_routes(backup_request_limit: usize) -> Router {
    let uploads = Router::new()
        .route("/inspect", post(super::backup::backup_inspect_handler))
        .route("/restore", post(super::backup::backup_restore_handler))
        .route_layer(RequestBodyLimitLayer::new(backup_request_limit));
    Router::new()
        .route(
            "/api/backup/status",
            get(super::backup::backup_status_handler),
        )
        .route(
            "/api/backup/export",
            post(super::backup::backup_export_handler),
        )
        .route(
            "/api/backup/create",
            post(super::backup::backup_create_handler),
        )
        .route(
            "/api/backup/download/{filename}",
            get(super::backup::backup_download_handler),
        )
        .route(
            "/api/backup/{filename}",
            axum::routing::delete(super::backup::backup_delete_handler),
        )
        .nest("/api/backup", uploads)
}

pub(super) fn build_torrent_import_routes(
    imports: super::torrent_import::TorrentImports,
) -> Router {
    use super::torrent_import::{IMPORT_BODY_LIMIT_BYTES, QUEUE_BODY_LIMIT_BYTES};
    use axum::extract::DefaultBodyLimit;

    // A limit the handler reads the body under, not one in front of it: the
    // caller is checked first, and a body past it is answered with a code.
    Router::new()
        .route(
            "/api/import/qbittorrent/torrent",
            post(super::torrent_import::torrent_import_handler)
                .layer(DefaultBodyLimit::max(IMPORT_BODY_LIMIT_BYTES)),
        )
        .route(
            "/api/import/qbittorrent/queue",
            post(super::torrent_import::queue_import_handler)
                .layer(DefaultBodyLimit::max(QUEUE_BODY_LIMIT_BYTES)),
        )
        .layer(Extension(imports))
}

pub(super) fn build_router(runtime: super::ServerRuntime) -> Router {
    let super::ServerRuntime {
        schema,
        handle,
        pipeline_state,
        scheduled_resume,
        db,
        auth_cache,
        api_key_cache,
        backup,
        rss,
        watch_folder,
        metrics_exporter,
        config,
        base_url,
        security,
        disk_space,
        http_metrics,
        restart,
        torrents,
        torrent_create,
        torrent_availability,
        log_buffer,
        desktop_secret,
    } = runtime;
    let base_url_ext = super::assets::BaseUrl(Arc::new(base_url.clone()));
    let session_token = super::SessionToken(Arc::new(generate_api_key()));
    let request_security = Arc::new(security.clone());
    let login_limiter = super::auth::LoginRateLimiter::default();
    let setup_challenge = if security.authenticated_access_mode()
        && auth_cache.snapshot().is_none()
        && db
            .get_setting(SETUP_PENDING_SETTING_KEY)
            .ok()
            .flatten()
            .as_deref()
            .and_then(SetupPending::parse)
            == Some(SetupPending::Pending)
    {
        match super::setup_code::first_setup(&security) {
            FirstSetup::Code => {
                let (challenge, code) = super::setup_code::SetupChallenge::generate();
                crate::logging::announce_setup_code(&code);
                #[cfg(target_os = "android")]
                crate::android_host::setup_code(&code);
                tracing::warn!(
                    "first-time setup is waiting for the one-time setup code printed on the console (stderr)"
                );
                Some(challenge)
            }
            FirstSetup::Open => {
                tracing::info!("first-time setup is open to a browser on this machine");
                Some(super::setup_code::SetupChallenge::open())
            }
            FirstSetup::NotOffered => None,
        }
    } else {
        None
    };
    let backup_upload_limit =
        usize::try_from(security.backup_upload_limit_bytes).unwrap_or(usize::MAX);
    let backup_request_limit = backup_upload_limit
        .saturating_add(super::backup::BACKUP_MULTIPART_ENVELOPE_ALLOWANCE_BYTES);
    let request_auth = super::RequestAuthContext {
        db: db.clone(),
        auth_cache: auth_cache.clone(),
        api_key_cache: api_key_cache.clone(),
        session_token: session_token.clone(),
        security: Arc::clone(&request_security),
        oauth: Default::default(),
    };
    let job_torrents = super::jobs::JobTorrents(torrents.clone());
    let torrent_imports = super::torrent_import::TorrentImports::new(torrents.clone());
    let gate_auth = Arc::new(request_auth.clone());
    let gate_base_url = base_url_ext.clone();
    let other_devices_gate = middleware::from_fn(move |req: Request, next: Next| {
        super::pairing::refuse_other_devices(
            Arc::clone(&gate_auth),
            gate_base_url.clone(),
            req,
            next,
        )
    });
    let metrics_of_metadata = http_metrics.clone();
    let oauth_metadata = super::oauth::metadata_routes(&base_url_ext, request_auth.clone())
        .layer(other_devices_gate.clone())
        .layer(middleware::from_fn(move |req, next| {
            let http_metrics = metrics_of_metadata.clone();
            async move { super::request_metrics::track_requests(http_metrics, req, next).await }
        }));
    let torrent_facade = super::torrent_facade::TorrentFacadeContext::new(
        db.clone(),
        handle.clone(),
        scheduled_resume.clone(),
        config.clone(),
        auth_cache.clone(),
        api_key_cache.clone(),
        session_token.clone(),
        security.clone(),
        watch_folder.clone(),
        torrents,
        torrent_create,
        rss.clone(),
        super::torrent_facade::Api::LATEST,
        Some(Arc::clone(&disk_space)),
    );
    let sabnzbd_context = super::sabnzbd::SabnzbdFacadeContext::new(
        db.clone(),
        handle.clone(),
        pipeline_state.clone(),
        config.clone(),
        auth_cache.clone(),
        api_key_cache.clone(),
        session_token.clone(),
        security.clone(),
        rss.clone(),
        watch_folder.clone(),
        scheduled_resume.clone(),
        disk_space.reader(weaver_server_core::operations::StorageRoot::Complete),
        super::sabnzbd::Api::LATEST,
    )
    .with_download_capacity(
        disk_space.reader(weaver_server_core::operations::StorageRoot::Intermediate),
    );
    let nzbget_context = super::nzbget::NzbgetFacadeContext::new(
        db.clone(),
        handle.clone(),
        pipeline_state.clone(),
        config.clone(),
        auth_cache.clone(),
        api_key_cache.clone(),
        session_token.clone(),
        security.clone(),
        rss.clone(),
        watch_folder,
        scheduled_resume,
        disk_space.reader(weaver_server_core::operations::StorageRoot::Complete),
    );
    let script_callbacks =
        (!base_url.is_empty()).then(|| build_script_callback_routes(nzbget_context.clone()));
    let nzbget_rpc_routes = build_nzbget_rpc_routes(nzbget_context);

    // The MCP endpoint's diagnostics tools read what the diagnostics package
    // reads, through the same collectors and sanitizer.
    let mcp_state = super::mcp::McpState::new(
        schema.clone(),
        super::diagnostics::DiagnosticsSources {
            schema: schema.clone(),
            handle: handle.clone(),
            config: config.clone(),
            db: db.clone(),
            disk_space: Some(Arc::clone(&disk_space)),
            log_buffer,
            metrics: super::diagnostics::MetricsRender::exporter(
                metrics_exporter.clone(),
                Arc::clone(&disk_space),
                http_metrics.clone(),
            ),
            stored_names: Default::default(),
        },
    );

    let inner = Router::new()
        .route("/metrics", get(super::metrics::metrics_handler))
        // Probes live on the same router as everything else, so they inherit
        // the Host allowlist rather than opening an unguarded side door.
        .route("/healthz", get(super::health::healthz_handler))
        .route("/readyz", get(super::health::readyz_handler))
        // Public, and not found unless the desktop app started this server.
        .merge(super::desktop_proof::routes(desktop_secret))
        // Public while I2P browsing is on, and not found otherwise.
        .route(
            "/i2p/proxy.pac",
            get(super::i2p_browsing::proxy_pac_handler),
        )
        .merge(super::i2p_site::routes(super::i2p_site::I2pSites::of(
            handle.clone(),
        )))
        .route("/graphql", post(super::graphql::graphql_handler))
        .route("/mcp", post(super::mcp::mcp_handler))
        .route(
            "/graphql/ws",
            get(super::graphql::ws_handler::<weaver_server_api::WeaverSchema>),
        )
        .route(
            "/api/jobs/{job_id}/nzb",
            get(super::jobs::job_nzb_download_handler),
        )
        .route(
            "/api/uploads/{job_id}/nzb",
            get(super::jobs::upload_nzb_download_handler),
        )
        .route(
            "/api/uploads/{job_id}/torrent",
            get(super::jobs::upload_torrent_download_handler),
        )
        .route(
            "/api/jobs/{job_id}/output-file",
            get(super::jobs::job_output_file_download_get_handler)
                .post(super::jobs::job_output_file_download_handler),
        )
        .merge(build_backup_routes(backup_request_limit))
        .merge(build_torrent_import_routes(torrent_imports))
        .route("/api/announce", post(super::announce::announce_handler))
        .route("/api/system/restart", post(super::system::restart_handler))
        .route(
            "/api/system/diagnostics",
            get(super::diagnostics::diagnostics_package_handler),
        )
        .route("/api/auth/setup", post(super::auth::setup_handler))
        .route("/api/login", post(super::auth::login_handler))
        .route("/api/pair", super::pairing::pair_route())
        .route(
            "/api/auth/verify",
            post(super::auth::verify_password_handler),
        )
        .route(
            "/api/auth/signout-all",
            post(super::auth::sign_out_all_handler),
        )
        .route("/api/logout", post(super::auth::logout_handler))
        .route("/api/auth/csrf", get(super::auth::csrf_handler))
        .route("/api/auth/status", get(super::auth::auth_status_handler))
        .merge(super::oidc::routes())
        .merge(super::passkey::routes())
        .merge(super::oauth::routes())
        .route("/", get(super::assets::static_handler))
        .fallback(get(super::assets::static_handler))
        .layer(middleware::from_fn(super::auth::enforce_browser_csrf))
        .layer(other_devices_gate.clone())
        // The download-client APIs take an API key and nothing else, whoever
        // is asking.
        .merge(
            nzbget_rpc_routes
                .merge(super::sabnzbd::build_sabnzbd_routes(sabnzbd_context))
                .merge(super::torrent_facade::build_torrent_facade_routes(
                    torrent_availability,
                    torrent_facade,
                ))
                .layer(middleware::from_fn(super::auth::enforce_browser_csrf)),
        )
        .layer(Extension(handle))
        .layer(Extension(pipeline_state))
        .layer(Extension(mcp_state))
        .layer(Extension(
            schema
                .data::<weaver_server_api::settings::appearance::AppearanceStore>()
                .cloned()
                .unwrap_or_default(),
        ))
        .layer(Extension(
            schema
                .data::<weaver_server_core::auth::oidc_sign_in::OidcSignIn>()
                .cloned(),
        ))
        .layer(Extension(
            schema
                .data::<weaver_server_core::auth::pairing::PairingService>()
                .cloned(),
        ))
        // The settings give the passes that the framed I2P sites are let in by.
        .layer(Extension(
            schema
                .data::<weaver_server_api::proxies::I2pSitePasses>()
                .cloned()
                .unwrap_or_default(),
        ))
        // The ceremonies under way are shared with the settings that add
        // passkeys.
        .layer(Extension(
            schema
                .data::<weaver_server_core::auth::Passkeys>()
                .cloned()
                .unwrap_or_default(),
        ))
        .layer(Extension(schema))
        .layer(Extension(backup))
        .layer(Extension(rss))
        .layer(Extension(db))
        .layer(Extension(auth_cache))
        .layer(Extension(login_limiter))
        .layer(Extension(api_key_cache))
        .layer(Extension(request_auth))
        .layer(Extension(job_torrents))
        .layer(Extension(metrics_exporter))
        // The diagnostics package reads the configured storage roots, so the
        // shared config is published alongside the collectors below rather than
        // being consumed by the NZBGet facade alone.
        .layer(Extension(config))
        // `build_router` consumes the `ServerRuntime`, so the two scrape-time
        // collectors are re-published as extensions; that is how the metrics
        // handler reaches them.
        .layer(Extension(disk_space))
        .layer(Extension(http_metrics.clone()))
        .layer(Extension(base_url_ext))
        .layer(Extension(security))
        .layer(Extension(session_token))
        .layer(Extension(restart))
        // Outermost of the inner router's layers, so the recorded duration
        // covers the handler and everything wrapped around it.
        .layer(middleware::from_fn(move |req, next| {
            let http_metrics = http_metrics.clone();
            async move { super::request_metrics::track_requests(http_metrics, req, next).await }
        }));

    let inner = if let Some(challenge) = setup_challenge {
        inner.layer(Extension(challenge))
    } else {
        inner
    };
    if base_url.is_empty() {
        inner.merge(oauth_metadata)
    } else {
        // The inner router's `.route("/", ...)` is hoisted as an exact match for
        // `{base_url}` by axum's nest, but `{base_url}/` (trailing slash) falls
        // through. Add an explicit redirect so both paths work.
        let bare = base_url.clone();
        Router::new()
            .route(
                &format!("{base_url}/"),
                get(move || async move { axum::response::Redirect::permanent(&bare) })
                    .layer(other_devices_gate),
            )
            .nest(&base_url, inner)
            .merge(oauth_metadata)
            .merge(script_callbacks.expect("nonempty base URL has script callback routes"))
    }
}

pub(super) fn with_http_host_validation(router: Router, security: RuntimeSecurityConfig) -> Router {
    let host_security = Arc::new(security);
    router.layer(middleware::from_fn(move |req, next| {
        let security = Arc::clone(&host_security);
        async move { enforce_http_host(&security, req, next).await }
    }))
}

// The policy of Weaver's own pages: none is framed, and a frame in one shows
// Weaver alone, wherever what it shows tries to take it. A browser holds each
// navigation of a frame to the policy of the page it is in.
pub(super) const PAGE_POLICY: &str = "frame-ancestors 'none'; frame-src 'self'";

// Browser protections every response carries, including refusals: the UI is
// never framed, content types are never sniffed, and paths under a base URL
// never leak to other sites through `Referer`.
pub(super) fn with_response_hardening(router: Router) -> Router {
    router.layer(middleware::from_fn(|req: Request, next: Next| async move {
        let mut response = next.run(req).await;
        let headers = response.headers_mut();
        for (name, value) in [
            (header::CONTENT_SECURITY_POLICY, PAGE_POLICY),
            (header::X_FRAME_OPTIONS, "DENY"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::REFERRER_POLICY, "same-origin"),
        ] {
            headers
                .entry(name)
                .or_insert(HeaderValue::from_static(value));
        }
        response
    }))
}

pub(super) fn build_nzbget_rpc_routes(
    nzbget_context: super::nzbget::NzbgetFacadeContext,
) -> Router {
    build_rpc_routes(nzbget_context, false)
}

pub(super) fn build_script_callback_routes(
    nzbget_context: super::nzbget::NzbgetFacadeContext,
) -> Router {
    build_rpc_routes(nzbget_context, true)
}

fn build_rpc_routes(
    nzbget_context: super::nzbget::NzbgetFacadeContext,
    script_only: bool,
) -> Router {
    // 32 MiB of JSON/XML envelope carries roughly 24 MiB of decoded base64 NZB
    // data, comfortably above observed real-world payloads while keeping the
    // fully-buffered RPC surface bounded independently of the core upload cap.
    let rpc_buffer_gate = Arc::new(tokio::sync::Semaphore::new(6));
    let nzbget_auth_context = nzbget_context.clone();
    let mut router = Router::new();
    // NZBGet answers with and without a trailing slash, and with the
    // credentials as a leading path segment; JSON-RPC also answers GET with
    // the method as a trailing segment.
    for prefix in ["", "/{credentials}"] {
        for slash in ["", "/"] {
            router = router
                .route(
                    &format!("{prefix}/jsonrpc{slash}"),
                    post(super::nzbget::jsonrpc_handler),
                )
                .route(
                    &format!("{prefix}/xmlrpc{slash}"),
                    post(super::nzbget::xmlrpc_handler),
                );
        }
        router = router.route(
            &format!("{prefix}/jsonrpc/{{method}}"),
            get(super::nzbget::jsonrpc_get_handler),
        );
    }
    router
        .route_layer(axum::extract::DefaultBodyLimit::max(
            NZBGET_RPC_BODY_LIMIT_BYTES,
        ))
        .layer(middleware::from_fn(move |mut req: Request, next: Next| {
            let rpc_buffer_gate = Arc::clone(&rpc_buffer_gate);
            let nzbget_auth_context = nzbget_auth_context.clone();
            async move {
                let path = req.uri().path().to_owned();
                if let Err(status) = super::nzbget::apply_path_credentials(&path, req.headers_mut())
                {
                    return super::nzbget::authentication_error_response(&path, status);
                }
                let scope = match super::nzbget::resolve_scope_for_facade(
                    &nzbget_auth_context,
                    req.headers(),
                )
                .await
                {
                    Ok(scope) => scope,
                    Err(status) => {
                        return super::nzbget::authentication_error_response(
                            req.uri().path(),
                            status,
                        );
                    }
                };
                if script_only && scope != weaver_server_core::auth::CallerScope::ScriptRun {
                    return super::nzbget::authentication_error_response(
                        &path,
                        StatusCode::FORBIDDEN,
                    );
                }
                req.extensions_mut()
                    .insert(super::nzbget::NzbgetCallerScope(scope));
                let Ok(_permit) = rpc_buffer_gate.acquire().await else {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                };
                next.run(req).await
            }
        }))
        .layer(Extension(nzbget_context))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::body::Body;
    use axum::http::{Method, Request};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn backup_routes_resolve_static_nested_and_filename_paths() {
        for prefix in ["", "/weaver"] {
            let routes = build_backup_routes(1024);
            let app = if prefix.is_empty() {
                routes
            } else {
                Router::new().nest(prefix, routes)
            }
            .route_layer(middleware::from_fn(
                |path: axum::extract::MatchedPath, _request: Request<Body>, _next: Next| async move {
                    path.as_str().to_owned()
                },
            ));
            for (method, path, matched) in [
                (Method::GET, "status", "status"),
                (Method::POST, "export", "export"),
                (Method::POST, "create", "create"),
                (Method::POST, "inspect", "inspect"),
                (Method::POST, "restore", "restore"),
                (Method::GET, "download/archive.enc", "download/{filename}"),
                (Method::DELETE, "archive.enc", "{filename}"),
            ] {
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(format!("{prefix}/api/backup/{path}"))
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let body = axum::body::to_bytes(response.into_body(), 1024)
                    .await
                    .unwrap();
                assert_eq!(
                    body.as_ref(),
                    format!("{prefix}/api/backup/{matched}").as_bytes()
                );
            }
        }
    }

    #[tokio::test]
    async fn torrent_import_routes_resolve_at_the_root_and_under_a_base() {
        for prefix in ["", "/weaver"] {
            let routes = build_torrent_import_routes(
                super::super::torrent_import::TorrentImports::new(None),
            );
            let app = if prefix.is_empty() {
                routes
            } else {
                Router::new().nest(prefix, routes)
            }
            .route_layer(middleware::from_fn(
                |path: axum::extract::MatchedPath, _request: Request<Body>, _next: Next| async move {
                    path.as_str().to_owned()
                },
            ));
            for path in ["torrent", "queue"] {
                let uri = format!("{prefix}/api/import/qbittorrent/{path}");
                let response = app
                    .clone()
                    .oneshot(Request::post(&uri).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let body = axum::body::to_bytes(response.into_body(), 1024)
                    .await
                    .unwrap();
                assert_eq!(body.as_ref(), uri.as_bytes());
            }
        }
    }

    fn guarded_router(security: RuntimeSecurityConfig, hits: Arc<AtomicUsize>) -> Router {
        let router = Router::new().fallback(move || {
            let hits = Arc::clone(&hits);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let mut response = StatusCode::OK.into_response();
                response.headers_mut().insert(
                    header::SET_COOKIE,
                    "weaver_session=local-admin"
                        .parse()
                        .expect("valid test cookie"),
                );
                response
            }
        });
        with_http_host_validation(router, security)
    }

    #[tokio::test]
    async fn disallowed_host_is_rejected_before_every_route_surface() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = guarded_router(RuntimeSecurityConfig::default(), Arc::clone(&hits));

        for (method, path) in [
            (Method::GET, "/"),
            (Method::GET, "/weaver/"),
            (Method::POST, "/graphql"),
            (Method::GET, "/graphql/ws"),
            (Method::POST, "/jsonrpc"),
            (Method::POST, "/api/backup/restore"),
            (Method::POST, "/api/import/qbittorrent/torrent"),
            (Method::POST, "/api/import/qbittorrent/queue"),
            (Method::GET, "/metrics"),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(header::HOST, "attacker.example.test")
                .body(Body::from(vec![0u8; 16 * 1024]))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();

            assert_eq!(response.status(), StatusCode::MISDIRECTED_REQUEST, "{path}");
            assert!(
                response.headers().get(header::SET_COOKIE).is_none(),
                "{path}"
            );
        }

        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn every_response_carries_browser_hardening_headers() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = with_response_hardening(guarded_router(
            RuntimeSecurityConfig::default(),
            Arc::clone(&hits),
        ));

        for host in ["localhost:9090", "attacker.example.test"] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/")
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let headers = response.headers();
            assert_eq!(
                headers[header::CONTENT_SECURITY_POLICY],
                "frame-ancestors 'none'; frame-src 'self'",
                "{host}"
            );
            assert_eq!(headers[header::X_FRAME_OPTIONS], "DENY", "{host}");
            assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff", "{host}");
            assert_eq!(headers[header::REFERRER_POLICY], "same-origin", "{host}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn host_guard_accepts_local_and_configured_authorities() {
        let security = {
            let mut security = RuntimeSecurityConfig::default();
            security.http_allowed_hosts =
                vec![HttpAuthority::parse("weaver.internal:8443").unwrap()];
            security
        };
        let hits = Arc::new(AtomicUsize::new(0));
        let app = guarded_router(security, Arc::clone(&hits));

        for host in [
            "localhost:9090",
            "127.0.0.1:9090",
            "[::1]:9090",
            "WEAVER.INTERNAL.:8443",
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/")
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{host}");
        }

        assert_eq!(hits.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn host_guard_rejects_missing_duplicate_malformed_and_conflicting_authorities() {
        let app = guarded_router(
            RuntimeSecurityConfig::default(),
            Arc::new(AtomicUsize::new(0)),
        );

        let missing = Request::builder().uri("/").body(Body::empty()).unwrap();
        assert_eq!(
            app.clone().oneshot(missing).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );

        let malformed = Request::builder()
            .uri("/")
            .header(header::HOST, "https://localhost")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(malformed).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );

        let mut duplicate = Request::builder()
            .uri("/")
            .header(header::HOST, "localhost")
            .body(Body::empty())
            .unwrap();
        duplicate
            .headers_mut()
            .append(header::HOST, "localhost".parse().unwrap());
        assert_eq!(
            app.clone().oneshot(duplicate).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );

        let conflicting = Request::builder()
            .uri("http://localhost/")
            .header(header::HOST, "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(conflicting).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );

        let forwarded_host = Request::builder()
            .uri("/")
            .header(header::HOST, "attacker.example.test")
            .header("x-forwarded-host", "localhost")
            .header("forwarded", "host=localhost")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(forwarded_host).await.unwrap().status(),
            StatusCode::MISDIRECTED_REQUEST
        );
    }
}
