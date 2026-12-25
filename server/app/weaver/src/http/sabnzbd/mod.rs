// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SABnzbd's HTTP API, answered from Weaver's queue and history, for
//! programs that drive a download client through it.
//!
//! A call is one request to one path, told apart by its `mode` and `name`
//! ([`mode`]). Its parameters come from the query and the body alike
//! ([`request`]). The version answered as is [`Api`]; everything else has
//! one file per concern.

mod add;
mod api;
mod config;
mod config_defaults;
mod edit;
mod filter;
mod format;
mod full_status;
mod header;
mod history;
mod history_delete;
mod ids;
mod mode;
mod priority;
mod queue;
mod reply;
mod request;
mod status;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header as http_header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use weaver_json::json;
use weaver_server_core::auth::{ApiKeyCache, CallerScope, LoginAuthCache};
use weaver_server_core::operations::CapacityReader;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::model::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle, SharedPipelineState};

pub(super) use api::Api;
use mode::{HistoryCall, Mode, Needs, Output, QueueCall};
use reply::{ApiError, Refusal};
use request::Call;

// Uploads held in memory at one time, as the NZBGet facade bounds its own.
const UPLOADS_AT_ONCE: usize = 6;
// Room in a body for the framing and the parameters around an NZB.
const BODY_FRAMING_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct SabnzbdFacadeContext {
    db: Database,
    handle: SchedulerHandle,
    // The queue the handle drives, read in place.
    queue: SharedPipelineState,
    config: SharedConfig,
    auth_cache: LoginAuthCache,
    api_key_cache: ApiKeyCache,
    session_token: super::SessionToken,
    security: RuntimeSecurityConfig,
    scheduled_resume: weaver_server_api::ScheduledResumeCoordinator,
    // The latest free-space readings of the background sampler. No poll
    // touches the filesystem.
    complete_capacity: CapacityReader,
    download_capacity: CapacityReader,
    api: Api,
    started_at: Instant,
    // When this run began, so its `last_history_update` is not another's.
    started_secs: u64,
    uploads: Arc<tokio::sync::Semaphore>,
    // The history edits this facade made, part of `last_history_update`.
    history_edits: Arc<AtomicU64>,
}

impl SabnzbdFacadeContext {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        db: Database,
        handle: SchedulerHandle,
        queue: SharedPipelineState,
        config: SharedConfig,
        auth_cache: LoginAuthCache,
        api_key_cache: ApiKeyCache,
        session_token: super::SessionToken,
        security: RuntimeSecurityConfig,
        _rss: weaver_server_api::RssService,
        _watch_folder: weaver_server_core::watch_folder::WatchFolderService,
        scheduled_resume: weaver_server_api::ScheduledResumeCoordinator,
        complete_capacity: CapacityReader,
        api: Api,
    ) -> Self {
        Self {
            db,
            handle,
            queue,
            config,
            auth_cache,
            api_key_cache,
            session_token,
            security,
            scheduled_resume,
            download_capacity: complete_capacity.clone(),
            complete_capacity,
            api,
            started_at: Instant::now(),
            started_secs: format::now_secs(),
            uploads: Arc::new(tokio::sync::Semaphore::new(UPLOADS_AT_ONCE)),
            history_edits: Arc::default(),
        }
    }

    // The reading of the folder downloads are kept in, when it is not the
    // complete folder's.
    pub(super) fn with_download_capacity(mut self, reader: CapacityReader) -> Self {
        self.download_capacity = reader;
        self
    }

    // What `key` may do. A key a running script holds is for its own run
    // and opens nothing here.
    async fn scope(&self, key: Option<&str>) -> Result<CallerScope, Refusal> {
        let key = key.ok_or(Refusal::MissingKey)?;
        let value =
            HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| Refusal::IncorrectKey)?;
        let mut headers = HeaderMap::new();
        headers.insert(http_header::AUTHORIZATION, value);
        let scope = super::auth::resolve_caller(
            &self.db,
            &self.auth_cache,
            &self.api_key_cache,
            &self.session_token.0,
            &self.security,
            super::auth::BrowserSessionPolicy::Denied,
            &headers,
        )
        .await
        .map(|caller| caller.scope)
        .map_err(|status| match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Refusal::IncorrectKey,
            status => Refusal::Unchecked(status),
        })?;
        match scope {
            CallerScope::ScriptRun => Err(Refusal::IncorrectKey),
            CallerScope::Local | CallerScope::Read | CallerScope::Control | CallerScope::Admin => {
                Ok(scope)
            }
        }
    }

    // Passes only a key that may change the queue.
    async fn controller(&self, key: Option<&str>) -> Result<(), Refusal> {
        if self.scope(key).await?.can_control() {
            Ok(())
        } else {
            Err(Refusal::IncorrectKey)
        }
    }

    async fn allow(&self, needs: Needs, key: Option<&str>) -> Result<(), Refusal> {
        match needs {
            Needs::Nothing => Ok(()),
            Needs::Read => self.scope(key).await.map(|_| ()),
            Needs::Control => self.controller(key).await,
        }
    }

    // Runs `work` on the database off the async runtime.
    async fn read_history<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Database) -> Result<T, weaver_server_core::StateError> + Send + 'static,
    ) -> Result<T, ApiError> {
        let db = self.db.clone();
        match tokio::task::spawn_blocking(move || work(&db)).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => {
                tracing::warn!(target: "weaver::sabnzbd_facade", %error, "history read or edit failed");
                Err(ApiError::HistoryUnavailable)
            }
            Err(error) => {
                tracing::warn!(target: "weaver::sabnzbd_facade", %error, "history read or edit did not finish");
                Err(ApiError::HistoryUnavailable)
            }
        }
    }
}

// SABnzbd serves its API at the root and below its own base, `/sabnzbd`.
pub(super) fn build_sabnzbd_routes(ctx: SabnzbdFacadeContext) -> Router {
    let body_limit = ctx
        .security
        .nzb_upload_limit_bytes
        .saturating_add(BODY_FRAMING_BYTES);
    Router::new()
        .route("/api", get(handle).post(handle))
        .route("/sabnzbd/api", get(handle).post(handle))
        .route_layer(DefaultBodyLimit::max(
            usize::try_from(body_limit).unwrap_or(usize::MAX),
        ))
        .with_state(ctx)
}

async fn handle(State(ctx): State<SabnzbdFacadeContext>, request: Request) -> Response {
    let call = match request::read(&ctx, request).await {
        Ok(call) => call,
        Err(refusal) => return refusal.into_response(),
    };
    let mode = Mode::of(&call.params);
    if let Err(refusal) = ctx.allow(mode.needs(), call.params.credential()).await {
        return refusal.into_response();
    }
    match Output::of(&call.params) {
        Output::Xml => ApiError::UnsupportedFormat.into_response(),
        Output::Json => answer(&ctx, mode, call)
            .await
            .unwrap_or_else(IntoResponse::into_response),
    }
}

async fn answer(ctx: &SabnzbdFacadeContext, mode: Mode, call: Call) -> Result<Response, ApiError> {
    let params = &call.params;
    match mode {
        Mode::Version => Ok(reply::data(json!({ "version": ctx.api.version() }))),
        Mode::Auth => {
            // Which login the server takes, or what the shown key is.
            let kind = match params.filled("key") {
                Some(key) if ctx.scope(Some(key)).await.is_err() => "badkey",
                Some(_) | None => "apikey",
            };
            Ok(reply::data(json!({ "auth": kind })))
        }
        Mode::GetConfig => Ok(config::get(ctx, params).await),
        Mode::GetCategories => Ok(config::categories(ctx).await),
        // Weaver's scripts follow the category and take no name from a
        // client, so there is none to choose.
        Mode::GetScripts => Ok(reply::data(json!({ "scripts": ["None"] }))),
        Mode::FullStatus => Ok(full_status::get(ctx, params).await),
        Mode::Queue(QueueCall::List) => Ok(queue::list(ctx, params).await),
        Mode::Queue(QueueCall::Delete) => edit::delete(ctx, params).await,
        Mode::Queue(QueueCall::Pause) => edit::hold(ctx, params, true).await,
        Mode::Queue(QueueCall::Resume) => edit::hold(ctx, params, false).await,
        Mode::Queue(QueueCall::Priority) => edit::priority(ctx, params).await,
        Mode::History(HistoryCall::List) => history::list(ctx, params).await,
        Mode::History(HistoryCall::Delete) => history_delete::delete(ctx, params).await,
        Mode::AddFile => add::file(ctx, call).await,
        Mode::AddUrl => add::url(ctx, params).await,
        Mode::Pause => edit::hold_all(ctx, true).await,
        Mode::Resume => edit::hold_all(ctx, false).await,
        Mode::Retry => edit::retry(ctx, params).await,
        Mode::ChangeCategory => edit::category(ctx, params).await,
        Mode::ServerChange => Err(ApiError::ConfigurationLocked),
        Mode::Unbuilt | Mode::Unknown => Err(ApiError::NotImplemented),
    }
}
