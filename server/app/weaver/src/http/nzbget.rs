// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use weaver_server_core::history::event_kind::{EventKind, StoredEventKind};
use weaver_server_core::history::nzbget_state::HistoryNzbgetStateQueries;
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::history::timeline::HistoryTimelineQueries;
use weaver_server_core::jobs::error::{InputFault, InternalFault};
use weaver_server_core::jobs::queries::JobsQueries;
use weaver_server_core::post_processing::events::PostProcessingEventsCancelEventScriptsQueries;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::rss::RssQueries;
use weaver_server_core::servers::repository::ServersRepositoryQueries;

use axum::body::Bytes;
use axum::extract::Extension;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use serde::Deserialize;
use weaver_json::{ToJson, Value, json};
use weaver_server_api::{
    AttentionCode, Attribute, AttributeInput, CLIENT_REQUEST_ID_ATTRIBUTE_KEY,
    PRIORITY_ATTRIBUTE_KEY, QueueItem, QueueItemState, QueuePhase, QueuePhaseProgress,
    QueuePriority, QueueStateFacts, SubmissionOptions, SubmitNzbError, fetch_nzb_from_url,
    history_item_from_row, queue_item_from_job, queue_item_state,
    queue_item_state_for_download_accounting, submit_metadata, submit_nzb_bytes_with_options,
};
use weaver_server_core::auth::{ApiKeyCache, CallerScope, LoginAuthCache};
use weaver_server_core::history::NzbgetMarkStatus;
use weaver_server_core::jobs::job_failure::JobFailureCode;
use weaver_server_core::post_processing::hooks::UrlStatus;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::model::SharedConfig;
use weaver_server_core::{
    Database, FieldUpdate, HistoryFilter, JobId, JobStatus, JobUpdate, RssSeenDecision,
    SchedulerError, SchedulerHandle,
};
use weaver_server_disk::operations::disk::StorageCapacity;
use weaver_server_disk::store::Location;

#[cfg(test)]
use super::facade_shared::MAX_SUBMITTED_CATEGORY_BYTES;
pub(crate) use super::facade_shared::ended_queue_jobs;
use super::facade_shared::{
    AppendRejection, HISTORY_STAGE_KINDS, HistoryTimings, SUBMITTED_CATEGORY_FOR_KEY,
    SUBMITTED_CATEGORY_KEY, history_timings, record_submitted_category, release_name,
    reported_category,
};
use super::json_response::JsonResponse;

#[derive(Clone)]
pub(super) struct NzbgetFacadeContext {
    db: Database,
    handle: SchedulerHandle,
    // The queue the handle drives, read in place so a poll borrows rows
    // instead of copying the queue.
    queue: weaver_server_core::SharedPipelineState,
    config: SharedConfig,
    auth_cache: LoginAuthCache,
    api_key_cache: ApiKeyCache,
    session_token: super::SessionToken,
    security: RuntimeSecurityConfig,
    started_at: Instant,
    scheduled_resume: weaver_server_api::ScheduledResumeCoordinator,
    rss: weaver_server_api::RssService,
    watch_folder: weaver_server_core::watch_folder::WatchFolderService,
    // The complete root's latest free-space reading, from the pipeline's
    // background sampler. `status()` reads it and never stats the
    // filesystem, so a stalled mount cannot hold a poll.
    complete_capacity: weaver_server_core::operations::CapacityReader,
    // Memoized PARSE of DB-row (immutable) history, keyed by job id ->
    // `(completed_at, HistoryItem)`. A history row's `completed_at` never
    // changes once written, so a cache hit reuses the parsed item instead of
    // re-running `history_item_from_row` (metadata parse + title derivation)
    // for up to 1000 rows every poll. Only the PARSE is cached — the final
    // NZBGet entry (which folds in per-poll stage-timing fields derived from
    // `job_events`, a separate mutable source) is rebuilt fresh each call, so
    // a reprocess that appends new stage events is reflected immediately.
    history_cache: Arc<tokio::sync::Mutex<HistoryParseCache>>,
}

// The parsed history rows by job id, each with the `completed_at` it was
// parsed at, and a count of the edits that forgot one. A poll stores a
// parse only when no edit landed since it read its rows, so a poll that
// read a row before an edit cannot put the old parse back after the edit
// forgot it.
#[derive(Default)]
pub(super) struct HistoryParseCache {
    entries: std::collections::HashMap<u64, (i64, weaver_server_api::HistoryItem)>,
    edits: u64,
}

// Past this many entries the cache is emptied: a long-running server
// gathers one per job id ever polled.
const HISTORY_PARSE_CACHE_MAX: usize = 4000;

impl HistoryParseCache {
    // The edit count, read before a poll reads its rows.
    pub(super) fn edits(&self) -> u64 {
        self.edits
    }

    // The parse of `job_id` made at `completed_at`, if one is kept.
    pub(super) fn get(
        &self,
        job_id: u64,
        completed_at: i64,
    ) -> Option<weaver_server_api::HistoryItem> {
        self.entries
            .get(&job_id)
            .filter(|(at, _)| *at == completed_at)
            .map(|(_, item)| item.clone())
    }

    // Keeps a parse made from rows read when the edit count was
    // `read_at`; dropped when an edit has landed since.
    pub(super) fn store(
        &mut self,
        read_at: u64,
        job_id: u64,
        completed_at: i64,
        item: &weaver_server_api::HistoryItem,
    ) {
        if self.edits != read_at {
            return;
        }
        self.entries.insert(job_id, (completed_at, item.clone()));
    }

    // Empties the cache once it has grown past its ceiling.
    fn bound(&mut self) {
        if self.entries.len() > HISTORY_PARSE_CACHE_MAX {
            self.entries.clear();
        }
    }

    // An edit of `job_id`'s row landed: its parse goes, and no poll that
    // read rows before now stores one.
    pub(super) fn forget(&mut self, job_id: u64) {
        self.entries.remove(&job_id);
        self.edits = self.edits.wrapping_add(1);
    }
}

impl NzbgetFacadeContext {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        db: Database,
        handle: SchedulerHandle,
        queue: weaver_server_core::SharedPipelineState,
        config: SharedConfig,
        auth_cache: LoginAuthCache,
        api_key_cache: ApiKeyCache,
        session_token: super::SessionToken,
        security: RuntimeSecurityConfig,
        rss: weaver_server_api::RssService,
        watch_folder: weaver_server_core::watch_folder::WatchFolderService,
        scheduled_resume: weaver_server_api::ScheduledResumeCoordinator,
        complete_capacity: weaver_server_core::operations::CapacityReader,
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
            started_at: Instant::now(),
            scheduled_resume,
            rss,
            watch_folder,
            complete_capacity,
            history_cache: Arc::new(tokio::sync::Mutex::new(HistoryParseCache::default())),
        }
    }

    // Free bytes on the complete root from the sampler's last reading, or 0
    // before its first reading arrives.
    fn free_disk_space_bytes(&self) -> u64 {
        self.complete_capacity
            .current()
            .best_available_bytes()
            .unwrap_or(0)
    }
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Deserialize)]
struct RpcRequest {
    method: String,
    #[serde(default)]
    params: Option<Value>,
    #[serde(default)]
    id: Option<Value>,
}

#[derive(Debug)]
struct RpcError {
    code: i64,
    message: String,
}

impl RpcError {
    fn invalid_procedure(method: &str) -> Self {
        Self {
            code: 1,
            message: format!("Invalid procedure ({method})"),
        }
    }

    fn invalid_parameter(message: impl Into<String>) -> Self {
        Self {
            code: 2,
            message: format!("Invalid parameter ({})", message.into()),
        }
    }

    fn invalid_action(action: &str) -> Self {
        Self {
            code: 3,
            message: format!("Invalid action ({action})"),
        }
    }

    fn access_denied() -> Self {
        Self {
            code: 401,
            message: "Access denied".to_string(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct NzbgetCallerScope(pub(super) CallerScope);

pub(super) async fn jsonrpc_handler(
    Extension(ctx): Extension<NzbgetFacadeContext>,
    Extension(NzbgetCallerScope(scope)): Extension<NzbgetCallerScope>,
    body: Bytes,
) -> Response {
    #[cfg_attr(
        dylint_lib = "direct_json",
        allow(direct_json, reason = "the caller is told serde_json's error")
    )]
    let request = match serde_json::from_slice::<RpcRequest>(&body) {
        Ok(request) => request,
        Err(error) => {
            return rpc_error_response(
                StatusCode::OK,
                Value::Null,
                RpcError::invalid_parameter(format!("invalid JSON-RPC request: {error}")),
            );
        }
    };

    let id = request.id.clone().unwrap_or(Value::Null);
    run_jsonrpc(&ctx, scope, id, &request.method, request.params, None).await
}

// GET /jsonrpc/<method>?<p1>&<p2>...: the method comes from the path and the
// positional parameters from the query string. Only read methods answer over
// GET, so a cross-site link or image cannot change anything with credentials
// the browser has cached for this host.
pub(super) async fn jsonrpc_get_handler(
    Extension(ctx): Extension<NzbgetFacadeContext>,
    Extension(NzbgetCallerScope(scope)): Extension<NzbgetCallerScope>,
    axum::extract::Path(params): axum::extract::Path<HashMap<String, String>>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Response {
    let method = params.get("method").cloned().unwrap_or_default();
    let params = query.as_deref().map_or_default(get_query_params);
    let params = (!params.is_empty()).then_some(Value::Array(params));
    run_jsonrpc(
        &ctx,
        scope,
        Value::Null,
        &method,
        params,
        Some(RequiredScope::Read),
    )
    .await
}

async fn run_jsonrpc(
    ctx: &NzbgetFacadeContext,
    scope: CallerScope,
    id: Value,
    requested_method: &str,
    params: Option<Value>,
    allowed: Option<RequiredScope>,
) -> Response {
    let method = RpcMethod::named(requested_method)
        .filter(|method| allowed.is_none_or(|allowed| method.required_scope() == allowed));
    let Some(method) = method else {
        return rpc_error_response(
            StatusCode::OK,
            id,
            RpcError::invalid_procedure(requested_method),
        );
    };
    if !facade_method_allowed(scope, method) {
        return rpc_error_response(StatusCode::FORBIDDEN, id, RpcError::access_denied());
    }

    if method == RpcMethod::ListGroups {
        return listgroups_response(ctx, id, scope).await;
    }
    match dispatch_method(ctx, scope, method, params).await {
        Ok(result) => rpc_success_response(id, result),
        Err(error) => rpc_error_response(StatusCode::OK, id, error),
    }
}

// Query-string parameters for a GET call, in order. Each `name=value` pair
// contributes its value (a bare item contributes itself); `true`/`false` and
// integers are typed, everything else is a string.
fn get_query_params(query: &str) -> Vec<Value> {
    query
        .split('&')
        .filter(|item| !item.is_empty())
        .map(|item| {
            let raw = item.split_once('=').map_or(item, |(_, value)| value);
            let value = percent_decode(&raw.replace('+', " "));
            if value.eq_ignore_ascii_case("true") {
                Value::Bool(true)
            } else if value.eq_ignore_ascii_case("false") {
                Value::Bool(false)
            } else if let Ok(number) = value.parse::<i64>() {
                json!(number)
            } else {
                Value::String(value)
            }
        })
        .collect()
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && let Some(hex) = value.get(index + 1..index + 3)
            && let Ok(byte) = u8::from_str_radix(hex, 16)
        {
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy_owned(decoded)
}

// NZBGet also takes credentials as a leading path segment:
// `/<user>:<pass>/jsonrpc` or `/<user>:<pass>/xmlrpc`. As with Basic auth the
// user name is ignored and the password is the API key. The segment is turned
// into a bearer header before any authentication runs and before the body is
// read; it is never logged.
pub(super) fn apply_path_credentials(
    path: &str,
    headers: &mut HeaderMap,
) -> Result<(), StatusCode> {
    let segments = path.split('/').collect::<Vec<_>>();
    let Some(credentials) = segments
        .array_windows::<2>()
        .find(|pair| matches!(pair[1], "jsonrpc" | "xmlrpc") && pair[0].contains(':'))
        .map(|pair| pair[0])
    else {
        return Ok(());
    };
    let credentials = percent_decode(credentials);
    let (_user, password) = credentials
        .split_once(':')
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let password = password.trim();
    if password.is_empty() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    insert_bearer(headers, password.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequiredScope {
    Read,
    Control,
    Admin,
}

// Every procedure the facade answers. A name is read without its case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RpcMethod {
    Version,
    Append,
    AppendUrl,
    Status,
    ListGroups,
    ListFiles,
    History,
    Config,
    LoadConfig,
    LoadExtensions,
    EditQueue,
    Log,
    LoadLog,
    PostQueue,
    UrlQueue,
    ServerVolumes,
    ViewFeed,
    PreviewFeed,
    FetchFeeds,
    PauseDownload,
    PauseDownload2,
    ResumeDownload,
    ResumeDownload2,
    PausePost,
    ResumePost,
    PauseScan,
    ResumeScan,
    ScheduleResume,
    Rate,
    WriteLog,
}

impl RpcMethod {
    fn named(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "version" => Self::Version,
            "append" => Self::Append,
            "appendurl" => Self::AppendUrl,
            "status" => Self::Status,
            "listgroups" => Self::ListGroups,
            "listfiles" => Self::ListFiles,
            "history" => Self::History,
            "config" => Self::Config,
            "loadconfig" => Self::LoadConfig,
            "loadextensions" => Self::LoadExtensions,
            "editqueue" => Self::EditQueue,
            "log" => Self::Log,
            "loadlog" => Self::LoadLog,
            "postqueue" => Self::PostQueue,
            "urlqueue" => Self::UrlQueue,
            "servervolumes" => Self::ServerVolumes,
            "viewfeed" => Self::ViewFeed,
            "previewfeed" => Self::PreviewFeed,
            "fetchfeeds" => Self::FetchFeeds,
            "pausedownload" => Self::PauseDownload,
            "pausedownload2" => Self::PauseDownload2,
            "resumedownload" => Self::ResumeDownload,
            "resumedownload2" => Self::ResumeDownload2,
            "pausepost" => Self::PausePost,
            "resumepost" => Self::ResumePost,
            "pausescan" => Self::PauseScan,
            "resumescan" => Self::ResumeScan,
            "scheduleresume" => Self::ScheduleResume,
            "rate" => Self::Rate,
            "writelog" => Self::WriteLog,
            _ => return None,
        })
    }

    const fn required_scope(self) -> RequiredScope {
        match self {
            Self::Version
            | Self::Status
            | Self::ListGroups
            | Self::ListFiles
            | Self::History
            | Self::Config
            | Self::LoadConfig
            | Self::Log
            | Self::LoadLog
            | Self::PostQueue
            | Self::UrlQueue
            | Self::ServerVolumes => RequiredScope::Read,
            // viewfeed/previewfeed return RSS item download URLs, which routinely
            // embed a site's API keys: only an Admin reads them whole, and any
            // other caller their scheme, host and port.
            Self::Append
            | Self::AppendUrl
            | Self::EditQueue
            | Self::PauseDownload
            | Self::PauseDownload2
            | Self::ResumeDownload
            | Self::ResumeDownload2
            | Self::PausePost
            | Self::ResumePost
            | Self::PauseScan
            | Self::ResumeScan
            | Self::ScheduleResume
            | Self::Rate
            | Self::WriteLog
            | Self::FetchFeeds
            | Self::ViewFeed
            | Self::PreviewFeed => RequiredScope::Control,
            Self::LoadExtensions => RequiredScope::Admin,
        }
    }

    // Callback credentials retain queue compatibility without inheriting
    // feed access (including URLs containing a site's credentials).
    const fn open_to_scripts(self) -> bool {
        match self {
            Self::Version
            | Self::Status
            | Self::ListGroups
            | Self::ListFiles
            | Self::History
            | Self::Config
            | Self::LoadConfig
            | Self::Log
            | Self::LoadLog
            | Self::PostQueue
            | Self::UrlQueue
            | Self::ServerVolumes
            | Self::Append
            | Self::AppendUrl
            | Self::EditQueue
            | Self::PauseDownload
            | Self::PauseDownload2
            | Self::ResumeDownload
            | Self::ResumeDownload2
            | Self::PausePost
            | Self::ResumePost
            | Self::PauseScan
            | Self::ResumeScan
            | Self::ScheduleResume
            | Self::Rate
            | Self::WriteLog => true,
            Self::FetchFeeds | Self::ViewFeed | Self::PreviewFeed | Self::LoadExtensions => false,
        }
    }
}

fn facade_method_allowed(scope: CallerScope, method: RpcMethod) -> bool {
    if scope == CallerScope::ScriptRun {
        return method.open_to_scripts();
    }
    match method.required_scope() {
        RequiredScope::Read => scope.can_read(),
        RequiredScope::Control => scope.can_control(),
        RequiredScope::Admin => scope.is_admin(),
    }
}

async fn dispatch_method(
    ctx: &NzbgetFacadeContext,
    scope: CallerScope,
    method: RpcMethod,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    match method {
        RpcMethod::Version => Ok(json!(
            weaver_server_core::post_processing::runner::NZBGET_COMPAT_VERSION
        )),
        RpcMethod::Append => append(ctx, params).await,
        RpcMethod::AppendUrl => append_url(ctx, params).await,
        RpcMethod::Status => status(ctx).await,
        RpcMethod::ListGroups => listgroups(ctx, scope).await,
        RpcMethod::ListFiles => listfiles(ctx, params).await,
        RpcMethod::History => history(ctx, params, scope).await,
        // NZBGet distinguishes current values (`config`) from on-disk values
        // (`loadconfig`); weaver has a single live config. nzb360 reads its
        // category list from `loadconfig`.
        RpcMethod::Config | RpcMethod::LoadConfig => config(ctx).await,
        RpcMethod::LoadExtensions => loadextensions(ctx).await,
        RpcMethod::EditQueue => editqueue(ctx, params).await,
        RpcMethod::Log => log_entries(ctx, params).await,
        RpcMethod::LoadLog => loadlog(ctx, params).await,
        RpcMethod::PostQueue => postqueue(ctx).await,
        RpcMethod::UrlQueue => Ok(Value::Array(Vec::new())),
        RpcMethod::ServerVolumes => servervolumes(ctx).await,
        RpcMethod::ViewFeed => viewfeed(ctx, scope, params, false).await,
        RpcMethod::PreviewFeed => viewfeed(ctx, scope, params, true).await,
        RpcMethod::FetchFeeds => fetch_feeds(ctx),
        RpcMethod::PauseDownload | RpcMethod::PauseDownload2 => pause_download(ctx).await,
        RpcMethod::ResumeDownload | RpcMethod::ResumeDownload2 => resume_download(ctx).await,
        RpcMethod::PausePost => pause_post_processing(ctx).await,
        RpcMethod::ResumePost => resume_post_processing(ctx).await,
        RpcMethod::PauseScan => set_scan_paused(ctx, true).await,
        RpcMethod::ResumeScan => set_scan_paused(ctx, false).await,
        RpcMethod::ScheduleResume => scheduleresume(ctx, params).await,
        RpcMethod::Rate => rate(ctx, params).await,
        RpcMethod::WriteLog => writelog(params),
    }
}

pub(super) async fn resolve_scope_for_facade(
    ctx: &NzbgetFacadeContext,
    headers: &HeaderMap,
) -> Result<CallerScope, StatusCode> {
    let mut headers = normalize_nzbget_auth_headers(headers)?;
    // The compatibility facade is machine-only: it deliberately accepts only
    // persistent API keys, never either browser cookie.
    headers.remove(header::COOKIE);
    // A script calling back with its run's token, given to it as the control
    // password. It may control the queue for as long as its run lasts, and
    // the token is worth nothing once the run has ended.
    if super::auth::resolve_script_run(&ctx.db, &headers)
        .await
        .is_some()
    {
        return Ok(CallerScope::ScriptRun);
    }
    super::auth::resolve_caller(
        &ctx.db,
        &ctx.auth_cache,
        &ctx.api_key_cache,
        &ctx.session_token.0,
        &ctx.security,
        super::auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await
    .map(|caller| caller.scope)
}

fn normalize_nzbget_auth_headers(headers: &HeaderMap) -> Result<HeaderMap, StatusCode> {
    let mut normalized = headers.clone();
    if let Some(token) = basic_password_token(headers.get(header::AUTHORIZATION))? {
        insert_bearer(&mut normalized, token)?;
        return Ok(normalized);
    }
    if let Some(token) = basic_password_token(headers.get("x-authorization"))? {
        insert_bearer(&mut normalized, token)?;
    }
    Ok(normalized)
}

fn basic_password_token(value: Option<&HeaderValue>) -> Result<Option<String>, StatusCode> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(login) = super::auth::basic_login(value).map_err(|_| StatusCode::UNAUTHORIZED)? else {
        return Ok(None);
    };
    let password = login.password.trim();
    if password.is_empty() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(Some(password.to_string()))
}

fn insert_bearer(headers: &mut HeaderMap, token: String) -> Result<(), StatusCode> {
    let value =
        HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| StatusCode::UNAUTHORIZED)?;
    headers.insert(header::AUTHORIZATION, value);
    Ok(())
}

fn rpc_success_response(id: Value, result: Value) -> Response {
    JsonResponse(json!({
        "version": "1.1",
        "id": id,
        "result": result,
    }))
    .into_response()
}

fn rpc_error_response(status: StatusCode, id: Value, error: RpcError) -> Response {
    (
        status,
        JsonResponse(json!({
            "version": "1.1",
            "id": id,
            "error": {
                "name": "JSONRPCError",
                "code": error.code,
                "message": error.message,
            },
        })),
    )
        .into_response()
}

// ---- XML-RPC transport ----------------------------------------------------
//
// nzb360 (the dominant mobile NZBGet client) speaks XML-RPC exclusively:
// POST /xmlrpc with a <methodCall> body and HTTP Basic auth. The calls are
// decoded into the same weaver_json values the JSON-RPC dispatcher consumes,
// so every facade method is reachable over both transports.

const XMLRPC_MAX_DEPTH: usize = 32;
const XMLRPC_MAX_PARAMS: usize = 64;

struct XmlRpcCall {
    method: String,
    params: Vec<Value>,
}

// Why a request body is not an XML-RPC call.
#[derive(Debug)]
enum XmlRpcFault {
    Xml(quick_xml::Error),
    Entity(quick_xml::escape::EscapeError),
    TooManyParameters,
    TooDeep,
    NoMethodCall,
    NoMethodName,
    EndedInElement(String),
    MarkupInElement(String),
    EndedInValue,
    EndedInArray,
    EndedInStruct,
    NotAnInteger(String),
    NotADouble(String),
    UnknownType(String),
    StrangerInArray(String),
    StrangerInStruct(String),
    UnnamedMember,
}

impl std::fmt::Display for XmlRpcFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Xml(error) => write!(f, "{error}"),
            Self::Entity(error) => write!(f, "{error}"),
            Self::TooManyParameters => write!(f, "more than {XMLRPC_MAX_PARAMS} parameters"),
            Self::TooDeep => f.write_str("value nesting too deep"),
            Self::NoMethodCall => f.write_str("missing methodCall element"),
            Self::NoMethodName => f.write_str("missing methodName"),
            Self::EndedInElement(end) => write!(f, "unexpected EOF inside <{end}>"),
            Self::MarkupInElement(end) => write!(f, "unexpected markup inside <{end}>"),
            Self::EndedInValue => f.write_str("unexpected EOF inside value"),
            Self::EndedInArray => f.write_str("unexpected EOF inside array"),
            Self::EndedInStruct => f.write_str("unexpected EOF inside struct"),
            Self::NotAnInteger(text) => write!(f, "invalid integer '{text}'"),
            Self::NotADouble(text) => write!(f, "invalid double '{text}'"),
            Self::UnknownType(name) => write!(f, "unsupported XML-RPC value type '{name}'"),
            Self::StrangerInArray(name) => write!(f, "unexpected element '{name}' in array"),
            Self::StrangerInStruct(name) => write!(f, "unexpected element '{name}' in struct"),
            Self::UnnamedMember => f.write_str("struct value without name"),
        }
    }
}

pub(super) async fn xmlrpc_handler(
    Extension(ctx): Extension<NzbgetFacadeContext>,
    Extension(NzbgetCallerScope(scope)): Extension<NzbgetCallerScope>,
    body: Bytes,
) -> Response {
    let call = match parse_xmlrpc_call(&body) {
        Ok(call) => call,
        Err(error) => {
            return xmlrpc_fault_response(
                StatusCode::OK,
                RpcError::invalid_parameter(format!("invalid XML-RPC request: {error}")),
            );
        }
    };

    let Some(method) = RpcMethod::named(&call.method) else {
        return xmlrpc_fault_response(StatusCode::OK, RpcError::invalid_procedure(&call.method));
    };
    if !facade_method_allowed(scope, method) {
        return xmlrpc_fault_response(StatusCode::FORBIDDEN, RpcError::access_denied());
    }

    let params = if call.params.is_empty() {
        None
    } else {
        Some(Value::Array(call.params))
    };
    match dispatch_method(&ctx, scope, method, params).await {
        Ok(result) => xmlrpc_success_response(&result),
        Err(error) => xmlrpc_fault_response(StatusCode::OK, error),
    }
}

pub(super) fn authentication_error_response(path: &str, status: StatusCode) -> Response {
    let mut response = if path.trim_end_matches('/').ends_with("/xmlrpc") {
        xmlrpc_fault_response(status, RpcError::access_denied())
    } else {
        rpc_error_response(status, Value::Null, RpcError::access_denied())
    };
    // Clients that wait for a challenge before sending Basic credentials
    // need one on every 401.
    if status == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"weaver\""),
        );
    }
    response
}

fn xml_local_name(name: &str) -> &str {
    match name.find(':') {
        Some(index) => &name[index + 1..],
        None => name,
    }
}

fn xml_decode_text(event: &quick_xml::events::BytesText<'_>) -> Result<String, XmlRpcFault> {
    let decoded = event.xml_content(quick_xml::XmlVersion::Implicit1_0);
    Ok(quick_xml::escape::unescape(&decoded)
        .map(|text| text.into_owned())
        .unwrap_or_else(|_| decoded.into_owned()))
}

fn parse_xmlrpc_call(body: &[u8]) -> Result<XmlRpcCall, XmlRpcFault> {
    let mut reader = quick_xml::Reader::from_reader(body);
    // Do NOT trim text globally: it strips significant whitespace from string
    // params (e.g. an unpack password "* secret" or a whitespace-only password),
    // silently corrupting them. The typed int/bool/double parsers and the method
    // name trim themselves; struct member names are trimmed explicitly below.
    reader.config_mut().trim_text(false);
    let mut buf = Vec::new();
    let mut method: Option<String> = None;
    let mut params = Vec::new();
    let mut saw_method_call = false;

    loop {
        match reader.read_event_into(&mut buf).map_err(XmlRpcFault::Xml)? {
            quick_xml::events::Event::Eof => break,
            quick_xml::events::Event::Start(event) => {
                let name = xml_local_name(event.name().as_ref()).to_owned();
                match name.as_str() {
                    "methodCall" => saw_method_call = true,
                    "methodName" => {
                        method = Some(read_xml_text_until_end(&mut reader, "methodName")?);
                    }
                    "value" => {
                        if params.len() >= XMLRPC_MAX_PARAMS {
                            return Err(XmlRpcFault::TooManyParameters);
                        }
                        params.push(parse_xmlrpc_value(&mut reader, 0)?);
                    }
                    // methodCall/params/param are structural containers.
                    _ => {}
                }
            }
            // A self-closing <value/> is an empty-string param. Without this arm
            // it falls through and is dropped, shifting every later positional
            // argument left (parse_xmlrpc_array already handles it this way).
            quick_xml::events::Event::Empty(event)
                if xml_local_name(event.name().as_ref()) == "value" =>
            {
                if params.len() >= XMLRPC_MAX_PARAMS {
                    return Err(XmlRpcFault::TooManyParameters);
                }
                params.push(Value::String(String::new()));
            }
            _ => {}
        }
        buf.clear();
    }

    if !saw_method_call {
        return Err(XmlRpcFault::NoMethodCall);
    }
    let method = method
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
        .ok_or(XmlRpcFault::NoMethodName)?;
    Ok(XmlRpcCall { method, params })
}

fn read_xml_text_until_end(
    reader: &mut quick_xml::Reader<&[u8]>,
    end: &str,
) -> Result<String, XmlRpcFault> {
    let mut buf = Vec::new();
    let mut text = String::new();
    loop {
        match reader.read_event_into(&mut buf).map_err(XmlRpcFault::Xml)? {
            quick_xml::events::Event::Text(event) => text.push_str(&xml_decode_text(&event)?),
            quick_xml::events::Event::CData(event) => {
                text.push_str(event.as_ref());
            }
            // quick-xml tokenizes each entity reference (&amp; &lt; &#65; …)
            // as its own event; without this arm the catch-all below faults the
            // whole call on any typed value containing an entity — real download
            // URLs (`&`), filenames, and passwords with & < > ".
            quick_xml::events::Event::GeneralRef(event) => {
                let raw = format!("&{};", event.as_ref());
                text.push_str(&quick_xml::escape::unescape(&raw).map_err(XmlRpcFault::Entity)?);
            }
            quick_xml::events::Event::End(event)
                if xml_local_name(event.name().as_ref()) == end =>
            {
                return Ok(text);
            }
            quick_xml::events::Event::Eof => {
                return Err(XmlRpcFault::EndedInElement(end.to_owned()));
            }
            _ => {
                return Err(XmlRpcFault::MarkupInElement(end.to_owned()));
            }
        }
        buf.clear();
    }
}

// Parse one XML-RPC `<value>`; the opening tag has already been consumed.
fn parse_xmlrpc_value(
    reader: &mut quick_xml::Reader<&[u8]>,
    depth: usize,
) -> Result<Value, XmlRpcFault> {
    if depth > XMLRPC_MAX_DEPTH {
        return Err(XmlRpcFault::TooDeep);
    }
    let mut buf = Vec::new();
    let mut text = String::new();
    let mut typed: Option<Value> = None;

    loop {
        match reader.read_event_into(&mut buf).map_err(XmlRpcFault::Xml)? {
            quick_xml::events::Event::Text(event) => text.push_str(&xml_decode_text(&event)?),
            quick_xml::events::Event::CData(event) => {
                text.push_str(event.as_ref());
            }
            // Resolve entity refs into the
            // text buffer, so an untyped <value>a&amp;b</value> becomes "a&b"
            // instead of silently dropping the entity.
            quick_xml::events::Event::GeneralRef(event) => {
                let raw = format!("&{};", event.as_ref());
                text.push_str(&quick_xml::escape::unescape(&raw).map_err(XmlRpcFault::Entity)?);
            }
            quick_xml::events::Event::Start(event) => {
                let name = xml_local_name(event.name().as_ref()).to_owned();
                let value = match name.as_str() {
                    // Base64 payloads stay textual: the append handler decodes
                    // base64 content itself, matching NZBGet's string usage.
                    "string" | "base64" | "dateTime.iso8601" => {
                        Value::String(read_xml_text_until_end(reader, &name)?)
                    }
                    "i4" | "int" | "i8" => {
                        let text = read_xml_text_until_end(reader, &name)?;
                        let parsed = text
                            .trim()
                            .parse::<i64>()
                            .map_err(|_| XmlRpcFault::NotAnInteger(text.trim().to_owned()))?;
                        Value::from(parsed)
                    }
                    "boolean" => {
                        let text = read_xml_text_until_end(reader, &name)?;
                        Value::Bool(matches!(text.trim(), "1" | "true" | "TRUE" | "True"))
                    }
                    "double" => {
                        let text = read_xml_text_until_end(reader, &name)?;
                        let parsed = text
                            .trim()
                            .parse::<f64>()
                            .map_err(|_| XmlRpcFault::NotADouble(text.trim().to_owned()))?;
                        json!(parsed)
                    }
                    "nil" => {
                        read_xml_text_until_end(reader, &name)?;
                        Value::Null
                    }
                    "array" => parse_xmlrpc_array(reader, depth + 1)?,
                    "struct" => parse_xmlrpc_struct(reader, depth + 1)?,
                    other => {
                        return Err(XmlRpcFault::UnknownType(other.to_owned()));
                    }
                };
                typed = Some(value);
            }
            quick_xml::events::Event::Empty(event) => {
                let name = xml_local_name(event.name().as_ref()).to_owned();
                typed = Some(match name.as_str() {
                    "nil" => Value::Null,
                    "array" => Value::Array(Vec::new()),
                    "struct" => Value::Object(weaver_json::Map::new()),
                    _ => Value::String(String::new()),
                });
            }
            quick_xml::events::Event::End(event)
                if xml_local_name(event.name().as_ref()) == "value" =>
            {
                // Untyped <value>text</value> is a string per the XML-RPC spec.
                // Trim only the untyped form (structural whitespace now reaches
                // us since trim_text is off); a typed <string> keeps its bytes.
                return Ok(typed.unwrap_or_else(|| {
                    Value::String(std::mem::take(&mut text).trim().to_string())
                }));
            }
            quick_xml::events::Event::Eof => return Err(XmlRpcFault::EndedInValue),
            _ => {}
        }
        buf.clear();
    }
}

fn parse_xmlrpc_array(
    reader: &mut quick_xml::Reader<&[u8]>,
    depth: usize,
) -> Result<Value, XmlRpcFault> {
    let mut buf = Vec::new();
    let mut items = Vec::new();
    loop {
        match reader.read_event_into(&mut buf).map_err(XmlRpcFault::Xml)? {
            quick_xml::events::Event::Start(event) => {
                let name = xml_local_name(event.name().as_ref()).to_owned();
                match name.as_str() {
                    "data" => {}
                    "value" => items.push(parse_xmlrpc_value(reader, depth + 1)?),
                    other => {
                        return Err(XmlRpcFault::StrangerInArray(other.to_owned()));
                    }
                }
            }
            quick_xml::events::Event::Empty(event)
                if xml_local_name(event.name().as_ref()) == "value" =>
            {
                items.push(Value::String(String::new()));
            }
            quick_xml::events::Event::End(event)
                if xml_local_name(event.name().as_ref()) == "array" =>
            {
                return Ok(Value::Array(items));
            }
            quick_xml::events::Event::Eof => return Err(XmlRpcFault::EndedInArray),
            _ => {}
        }
        buf.clear();
    }
}

fn parse_xmlrpc_struct(
    reader: &mut quick_xml::Reader<&[u8]>,
    depth: usize,
) -> Result<Value, XmlRpcFault> {
    let mut buf = Vec::new();
    let mut map = weaver_json::Map::new();
    let mut member_name: Option<String> = None;
    loop {
        match reader.read_event_into(&mut buf).map_err(XmlRpcFault::Xml)? {
            quick_xml::events::Event::Start(event) => {
                let name = xml_local_name(event.name().as_ref()).to_owned();
                match name.as_str() {
                    "member" => member_name = None,
                    "name" => {
                        // Keys are identifiers; trim explicitly since trim_text is off.
                        member_name =
                            Some(read_xml_text_until_end(reader, "name")?.trim().to_string());
                    }
                    "value" => {
                        let value = parse_xmlrpc_value(reader, depth + 1)?;
                        let key = member_name.take().ok_or(XmlRpcFault::UnnamedMember)?;
                        map.insert(key, value);
                    }
                    other => {
                        return Err(XmlRpcFault::StrangerInStruct(other.to_owned()));
                    }
                }
            }
            // Self-closing <value/> for a member is an empty string, matching the
            // <value/> handling in parse_xmlrpc_call/array; without it the member
            // is silently dropped (and even bypasses the unexpected-element guard).
            quick_xml::events::Event::Empty(event)
                if xml_local_name(event.name().as_ref()) == "value" =>
            {
                let key = member_name.take().ok_or(XmlRpcFault::UnnamedMember)?;
                map.insert(key, Value::String(String::new()));
            }
            quick_xml::events::Event::End(event)
                if xml_local_name(event.name().as_ref()) == "struct" =>
            {
                return Ok(Value::Object(map));
            }
            quick_xml::events::Event::Eof => return Err(XmlRpcFault::EndedInStruct),
            _ => {}
        }
        buf.clear();
    }
}

fn xmlrpc_success_response(result: &Value) -> Response {
    let mut body = String::with_capacity(1024);
    body.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    body.push_str("<methodResponse><params><param>");
    write_xmlrpc_value(&mut body, result);
    body.push_str("</param></params></methodResponse>");
    (
        [(header::CONTENT_TYPE, HeaderValue::from_static("text/xml"))],
        body,
    )
        .into_response()
}

fn xmlrpc_fault_response(status: StatusCode, error: RpcError) -> Response {
    let mut body = String::with_capacity(256);
    body.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    body.push_str("<methodResponse><fault>");
    write_xmlrpc_value(
        &mut body,
        &json!({
            "faultCode": error.code,
            "faultString": error.message,
        }),
    );
    body.push_str("</fault></methodResponse>");
    (
        status,
        [(header::CONTENT_TYPE, HeaderValue::from_static("text/xml"))],
        body,
    )
        .into_response()
}

fn write_xmlrpc_value(out: &mut String, value: &Value) {
    use std::fmt::Write as _;

    out.push_str("<value>");
    match value {
        Value::Null => out.push_str("<nil/>"),
        Value::Bool(value) => {
            out.push_str("<boolean>");
            out.push(if *value { '1' } else { '0' });
            out.push_str("</boolean>");
        }
        Value::Number(value) => {
            // `<i4>` is a signed 32-bit integer. A value outside that range
            // goes out as `<i8>`, which keeps it exact; clamping would
            // silently corrupt a size rebuilt from its Lo and Hi halves.
            if let Some(int) = value.as_i64() {
                if i32::try_from(int).is_ok() {
                    let _ = write!(out, "<i4>{int}</i4>");
                } else {
                    let _ = write!(out, "<i8>{int}</i8>");
                }
            } else {
                let _ = write!(out, "<double>{}</double>", value.as_f64());
            }
        }
        Value::String(value) => {
            out.push_str("<string>");
            push_xml_escaped(out, value);
            out.push_str("</string>");
        }
        Value::Array(items) => {
            out.push_str("<array><data>");
            for item in items {
                write_xmlrpc_value(out, item);
            }
            out.push_str("</data></array>");
        }
        Value::Object(map) => {
            out.push_str("<struct>");
            for (key, item) in map {
                out.push_str("<member><name>");
                push_xml_escaped(out, key);
                out.push_str("</name>");
                write_xmlrpc_value(out, item);
                out.push_str("</member>");
            }
            out.push_str("</struct>");
        }
    }
    out.push_str("</value>");
}

fn push_xml_escaped(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
}

struct AppendRequest {
    filename: Option<String>,
    content_or_url: String,
    category: Option<String>,
    priority: i64,
    add_to_top: bool,
    add_paused: bool,
    dupe_key: Option<String>,
    dupe_score: Option<i64>,
    dupe_mode: Option<String>,
    parameters: Vec<(String, String)>,
}

async fn append(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let request = parse_append_params(params).map_err(|error| append_refused("", error))?;
    let requested_name = request.filename.clone().unwrap_or_default();
    let (nzb_bytes, fetched_filename, header_passwords) = if is_http_url(&request.content_or_url) {
        let fetched = match ctx.handle.proxy_runtime() {
            Some(runtime) => fetch_nzb_from_url(&runtime, &request.content_or_url).await,
            None => Err(weaver_server_core::ingest::NzbFetchFault::NoRoute.into()),
        };
        match fetched {
            Ok(fetched) => (fetched.bytes, fetched.filename, fetched.header_passwords),
            Err(error) => {
                raise_url_completed(
                    ctx,
                    &request.content_or_url,
                    request.category.as_deref(),
                    UrlStatus::Failure,
                )
                .await;
                return append_rejection_result(&requested_name, error);
            }
        }
    } else {
        // Strip ASCII whitespace before decoding: with trim_text off, typed
        // <base64>/<string> content now reaches us verbatim, and base64 is
        // canonically line-wrapped — the STANDARD engine rejects embedded
        // whitespace as an invalid byte. Base64 is pure ASCII, so filter at
        // the byte level into a pre-sized buffer instead of `.chars()`,
        // which would pay a UTF-8 decode per byte for content that can run
        // to hundreds of megabytes.
        let source = request.content_or_url.as_bytes();
        let mut cleaned = Vec::with_capacity(source.len());
        cleaned.extend(
            source
                .iter()
                .copied()
                .filter(|byte| !byte.is_ascii_whitespace()),
        );
        let bytes = BASE64_STANDARD.decode(&cleaned).map_err(|error| {
            append_refused(
                &requested_name,
                RpcError::invalid_parameter(format!("invalid base64: {error}")),
            )
        })?;
        (bytes, None, Vec::new())
    };

    let client_request_id = request
        .parameters
        .iter()
        .rev()
        .find_map(|(name, value)| (name == "drone").then(|| value.clone()));
    let mut attributes = vec![AttributeInput {
        key: PRIORITY_ATTRIBUTE_KEY.to_string(),
        value: priority_label(request.priority).as_str().to_string(),
    }];
    let dupe_key = request
        .dupe_key
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let dupe_mode = request
        .dupe_mode
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    if let Some(value) = dupe_key.clone() {
        attributes.push(AttributeInput {
            key: "nzbget.dupe_key".to_string(),
            value,
        });
    }
    if let Some(value) = request.dupe_score {
        attributes.push(AttributeInput {
            key: "nzbget.dupe_score".to_string(),
            value: value.to_string(),
        });
    }
    if let Some(value) = dupe_mode.clone() {
        attributes.push(AttributeInput {
            key: "nzbget.dupe_mode".to_string(),
            value,
        });
    }

    let mut metadata = submit_metadata(Some(attributes), client_request_id).map_err(|error| {
        append_refused(
            &requested_name,
            RpcError::invalid_parameter(error.to_string()),
        )
    })?;
    metadata.push((
        weaver_server_core::post_processing::scan::ADD_TO_TOP_KEY.into(),
        i32::from(request.add_to_top).to_string(),
    ));
    for (name, value) in &request.parameters {
        if weaver_server_core::post_processing::directives::valid_parameter_name(name)
            && !name.eq_ignore_ascii_case("*Unpack:Password")
        {
            metadata.retain(|(key, _)| key != name);
            metadata.push((name.clone(), value.clone()));
        }
    }
    // The parameters are held to the same bounds as the attributes they join.
    weaver_server_core::history::attributes::check_attribute_bounds(
        metadata
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map_err(|limit| {
        append_refused(
            &requested_name,
            RpcError::invalid_parameter(limit.to_string()),
        )
    })?;
    // An unresolvable category is refused by the submission itself; only a
    // category that resolves carries a label.
    let canonical_category = weaver_server_core::ingest::resolve_submission_category(
        &ctx.config,
        request.category.as_deref(),
    )
    .await
    .ok()
    .flatten();
    record_submitted_category(
        &mut metadata,
        request.category.as_deref(),
        canonical_category.as_deref(),
    );
    record_submitted_priority(&mut metadata, request.priority);
    if is_http_url(&request.content_or_url) {
        metadata.push((
            weaver_server_core::post_processing::scan::SOURCE_URL_KEY.into(),
            request.content_or_url.clone(),
        ));
    }
    let url_event = is_http_url(&request.content_or_url)
        .then(|| (request.content_or_url.clone(), request.category.clone()));
    let filename = request.filename.or(fetched_filename);
    let release = filename.clone().unwrap_or_default();
    let submitted = submit_nzb_bytes_with_options(
        &ctx.db,
        &ctx.handle,
        &ctx.config,
        &nzb_bytes,
        filename,
        request
            .parameters
            .iter()
            .rev()
            .find(|(name, _)| name.eq_ignore_ascii_case("*Unpack:Password"))
            .map(|(_, value)| value.clone()),
        request.category.clone(),
        metadata,
        SubmissionOptions {
            add_paused: request.add_paused,
            duplicate_mode: nzbget_duplicate_mode(
                dupe_mode.as_deref(),
                dupe_key.is_some(),
                request.dupe_score.is_some(),
            ),
            semantic_duplicate: dupe_key.as_deref().and_then(|key| {
                weaver_server_core::SemanticDuplicate::from_source(
                    key,
                    request.dupe_score.unwrap_or_default(),
                )
            }),
            origin: weaver_server_core::SubmissionOrigin::NzbGet,
            supplied_password_candidates:
                weaver_server_core::ingest::header_archive_password_candidates(
                    header_passwords.iter().map(String::as_str),
                ),
            ..SubmissionOptions::default()
        },
    )
    .await;
    // The URL outcome is known only once its NZB has been accepted or refused.
    if let Some((url, category)) = &url_event {
        let status = if submitted.is_ok() {
            UrlStatus::Success
        } else {
            UrlStatus::ScanFailure
        };
        raise_url_completed(ctx, url, category.as_deref(), status).await;
    }

    match submitted {
        Ok(submitted) => Ok(json!(submitted.job_id.0)),
        Err(error) => append_rejection_result(&release, error),
    }
}

async fn raise_url_completed(
    ctx: &NzbgetFacadeContext,
    url: &str,
    category: Option<&str>,
    status: UrlStatus,
) {
    if let Err(error) =
        weaver_server_core::post_processing::hooks::url_completed(&ctx.db, url, category, status)
            .await
    {
        tracing::warn!(%error, "could not raise URL script event");
    }
}

// Logs an append the facade refused before it reached submission. The
// release is named by its file name only: a fetch URL can carry credentials.
fn append_refused(release: &str, error: RpcError) -> RpcError {
    tracing::warn!(
        target: "weaver::nzbget_facade",
        release,
        kind = AppendRejection::InvalidRequest.as_str(),
        error = %error.message,
        "rejected NZB append"
    );
    error
}

fn append_rejection_result(release: &str, error: SubmitNzbError) -> Result<Value, RpcError> {
    let kind = AppendRejection::of(&error).as_str();
    if matches!(error, SubmitNzbError::DuplicateBlocked { .. }) {
        tracing::info!(
            target: "weaver::nzbget_facade",
            release,
            kind,
            error = %error,
            "rejected NZB append"
        );
    } else {
        tracing::warn!(
            target: "weaver::nzbget_facade",
            release,
            kind,
            error = %error,
            "rejected NZB append"
        );
    }
    match error {
        SubmitNzbError::Parse(_) | SubmitNzbError::Empty | SubmitNzbError::NotXml => Ok(json!(0)),
        SubmitNzbError::DuplicateBlocked { .. } => Ok(json!(0)),
        error => Err(RpcError::invalid_parameter(error.to_string())),
    }
}

fn nzbget_duplicate_mode(
    requested_mode: Option<&str>,
    _has_dupe_key: bool,
    _has_dupe_score: bool,
) -> weaver_server_core::DuplicateMode {
    requested_mode
        .and_then(weaver_server_core::DuplicateMode::from_persisted)
        // NZBGet defaults every append to SCORE. Without a non-empty key this
        // only leaves semantic grouping absent; fingerprint policy still runs.
        .unwrap_or(weaver_server_core::DuplicateMode::Score)
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod append_rejection_tests {
    use super::*;

    #[test]
    fn xmlrpc_integers_outside_i32_go_out_as_i8() {
        let write = |value: Value| {
            let mut out = String::new();
            write_xmlrpc_value(&mut out, &value);
            out
        };
        for (value, expected) in [
            (json!(0), "<value><i4>0</i4></value>"),
            (json!(i32::MAX), "<value><i4>2147483647</i4></value>"),
            (json!(i32::MIN), "<value><i4>-2147483648</i4></value>"),
            (
                json!(2_147_483_648_u64),
                "<value><i8>2147483648</i8></value>",
            ),
            (json!(u32::MAX), "<value><i8>4294967295</i8></value>"),
            (
                json!(-2_147_483_649_i64),
                "<value><i8>-2147483649</i8></value>",
            ),
            (
                json!(i64::MAX),
                "<value><i8>9223372036854775807</i8></value>",
            ),
        ] {
            assert_eq!(write(value.clone()), expected, "{value}");
        }
        // Read back, an `<i8>` is the same number.
        let call = concat!(
            "<methodCall><methodName>rate</methodName><params>",
            "<param><value><i8>4294967295</i8></value></param>",
            "</params></methodCall>",
        );
        let call = parse_xmlrpc_call(call.as_bytes()).unwrap();
        assert_eq!(call.params, vec![json!(4_294_967_295_u64)]);
    }

    #[test]
    fn parse_xmlrpc_call_resolves_entity_references() {
        // quick-xml 0.41 tokenizes each XML entity (&amp; &lt; &#65; …) as its own
        // event; the parser must resolve them, not fault. Real payloads this
        // guards: download URLs (with `&`), filenames, and unpack passwords with
        // & < > ". Covers a typed <string> and the untyped <value> form.
        let body = concat!(
            r#"<?xml version="1.0"?><methodCall><methodName>editqueue</methodName><params>"#,
            r#"<param><value><string>GroupSetParameter</string></value></param>"#,
            r#"<param><value><string>*Unpack:Password=p@ss&amp;w0rd &quot;x&quot; &lt;y&gt; &#65;</string></value></param>"#,
            r#"<param><value>plain &amp; untyped</value></param>"#,
            r#"</params></methodCall>"#,
        );
        let call = parse_xmlrpc_call(body.as_bytes()).expect("entity-bearing call must parse");
        assert_eq!(call.method, "editqueue");
        assert_eq!(
            call.params[1].as_str().unwrap(),
            "*Unpack:Password=p@ss&w0rd \"x\" <y> A"
        );
        assert_eq!(call.params[2].as_str().unwrap(), "plain & untyped");
    }

    #[test]
    fn each_rejection_is_named_by_its_kind() {
        let denied = || std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        assert_eq!(
            AppendRejection::of(&SubmitNzbError::Empty).as_str(),
            "empty"
        );
        assert_eq!(
            AppendRejection::of(&SubmitNzbError::NotXml).as_str(),
            "not xml"
        );
        assert_eq!(
            AppendRejection::of(&SubmitNzbError::Save(denied())).as_str(),
            "save"
        );
        assert_eq!(
            AppendRejection::of(&SubmitNzbError::Upload(denied())).as_str(),
            "upload"
        );
        assert_eq!(
            AppendRejection::of(
                &weaver_server_core::ingest::NzbFetchFault::Status(StatusCode::NOT_FOUND).into()
            )
            .as_str(),
            "fetch"
        );
        assert_eq!(
            AppendRejection::of(&SubmitNzbError::IdempotencyConflict { job_id: 7 }).as_str(),
            "idempotency conflict"
        );
    }

    #[test]
    fn append_rejection_result_returns_zero_for_parse_empty_and_notxml() {
        let parse_error = weaver_nzb::parse_nzb(b"not an nzb").unwrap_err();
        assert_eq!(
            append_rejection_result("", SubmitNzbError::Parse(parse_error)).unwrap(),
            json!(0)
        );
        assert_eq!(
            append_rejection_result("", SubmitNzbError::Empty).unwrap(),
            json!(0)
        );
        assert_eq!(
            append_rejection_result("", SubmitNzbError::NotXml).unwrap(),
            json!(0)
        );

        let error = append_rejection_result(
            "",
            weaver_server_core::ingest::NzbFetchFault::NoRoute.into(),
        )
        .unwrap_err();
        assert_eq!(error.code, 2);
        assert!(error.message.contains("NZB request has no route"));
    }

    #[test]
    fn nzbget_dupe_metadata_defaults_to_score_and_modes_are_case_insensitive() {
        use weaver_server_core::DuplicateMode;

        assert_eq!(
            nzbget_duplicate_mode(None, true, false),
            DuplicateMode::Score
        );
        assert_eq!(
            nzbget_duplicate_mode(None, false, true),
            DuplicateMode::Score
        );
        assert_eq!(
            nzbget_duplicate_mode(Some("aLl"), true, true),
            DuplicateMode::All
        );
        assert_eq!(
            nzbget_duplicate_mode(Some("FoRcE"), true, true),
            DuplicateMode::Force
        );
        assert_eq!(
            nzbget_duplicate_mode(None, false, false),
            DuplicateMode::Score
        );
    }

    #[test]
    fn append_parses_legacy_and_current_pp_parameter_layouts_in_last_value_order() {
        let legacy = parse_append_params(Some(json!([
            "legacy.nzb",
            "payload",
            "",
            0,
            false,
            false,
            "",
            0,
            "all",
            ["First:", "yes", "Second:", "on", "First:", "off"]
        ])))
        .unwrap();
        assert_eq!(
            legacy.parameters,
            vec![
                ("Second:".to_string(), "on".to_string()),
                ("First:".to_string(), "off".to_string())
            ]
        );

        let current = parse_append_params(Some(json!([
            "current.nzb",
            "payload",
            "",
            0,
            false,
            false,
            "",
            0,
            "all",
            true,
            ["First:", "1"]
        ])))
        .unwrap();
        assert_eq!(
            current.parameters,
            vec![("First:".to_string(), "1".to_string())]
        );
    }
}

fn parse_append_params(params: Option<Value>) -> Result<AppendRequest, RpcError> {
    let params = positional_params(params)?;
    if params.len() < 2 {
        return Err(RpcError::invalid_parameter(
            "append requires at least filename and content",
        ));
    }

    Ok(AppendRequest {
        filename: optional_string_param(&params, 0)?,
        content_or_url: required_string_param(&params, 1)?,
        category: optional_string_param(&params, 2)?,
        priority: optional_i64_param(&params, 3)?.unwrap_or(0),
        add_to_top: optional_bool_param(&params, 4)?.unwrap_or(false),
        add_paused: optional_bool_param(&params, 5)?.unwrap_or(false),
        dupe_key: optional_string_param(&params, 6)?,
        dupe_score: optional_i64_param(&params, 7)?,
        dupe_mode: optional_string_param(&params, 8)?,
        parameters: parse_parameter_pairs(params.get(append_parameter_index(&params)))?,
    })
}

fn append_parameter_index(params: &[Value]) -> usize {
    match params.get(9) {
        Some(Value::Bool(_) | Value::Number(_)) => 10,
        Some(Value::String(value))
            if matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "true" | "false" | "yes" | "no" | "on" | "off" | "1" | "0"
            ) =>
        {
            10
        }
        _ => 9,
    }
}

// Legacy (pre-v13) `appendurl(NZBFilename, Category, Priority, AddToTop,
// URL)` returning bool. nzb360 still submits URL adds through this shape;
// note the category/priority positions differ from `append` and the URL sits
// last. Clients that instead mirror append's ordering (URL in the content
// slot) are handled by delegating verbatim.
async fn append_url(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    let url_at = |index: usize| {
        optional_string_param(&params, index)
            .ok()
            .flatten()
            .filter(|value| is_http_url(value))
    };

    let append_shaped = if let Some(url) = url_at(4) {
        vec![
            params.first().cloned().unwrap_or(Value::Null),
            Value::String(url),
            params.get(1).cloned().unwrap_or(Value::Null),
            params.get(2).cloned().unwrap_or(Value::Null),
        ]
    } else if url_at(1).is_some() {
        params
    } else {
        return Err(RpcError::invalid_parameter(
            "appendurl requires an http(s) URL",
        ));
    };
    let result = append(ctx, Some(Value::Array(append_shaped))).await?;
    // appendurl reports success as a bool, not the created NZBID.
    let succeeded = result.as_i64().unwrap_or(0) > 0;
    Ok(json!(succeeded))
}

async fn status(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    // Sum and count over the queue rows in place, copying no job. Use the
    // download-accounting projection, not the user-facing queue state: the
    // pipeline force-projects `download_state = Downloading` for a
    // post-processing job with pending download work, so classifying off
    // `status` alone would flip `ServerStandBy` and the post/par counts for
    // those jobs. History rows are terminal and count toward none of these.
    let (remaining, post_job_count, any_active) = ctx.queue.read_queue(|inner| {
        let mut remaining = 0u64;
        let mut post_job_count = 0usize;
        let mut any_active = false;
        for row in &inner.jobs {
            let view = row.view(&inner.globals);
            let state = queue_item_state_for_download_accounting(QueueStateFacts::of_view(&view));
            let job = view.job();
            // What is still to come, the recovery held back until a loss
            // asks for it left out, as NZBGet leaves out its paused files.
            if !matches!(state, QueueItemState::Completed | QueueItemState::Failed) {
                remaining += job.remaining_bytes.min(job.wanted_bytes);
            }
            if matches!(view.status(), JobStatus::QueuedPostProcessing)
                || queue_item_state_in_post_processing(state)
            {
                post_job_count += 1;
            }
            any_active |= state == QueueItemState::Downloading;
        }
        (remaining, post_job_count, any_active)
    });
    let forced = 0u64;
    let metrics = ctx.handle.get_metrics();
    let download_rate = metrics.current_download_speed;
    let arr_download_rate = download_rate.min(i32::MAX as u64);
    let uptime_secs = ctx.started_at.elapsed().as_secs();
    // NZBGet's DownloadedSize/AverageDownloadRate are since-server-start. Use the
    // in-memory session counter alone; folding in persisted queue progress (a
    // recovered job's lifetime bytes) inflated both to garbage right after boot.
    let session_downloaded = metrics.bytes_downloaded;
    let average_rate = session_downloaded / uptime_secs.max(1);
    let arr_average_rate = average_rate.min(i32::MAX as u64);
    let download_block = ctx.handle.get_download_block();
    let config = ctx.config.read().await;
    // Weaver's limit of 0 lets nothing through; NZBGet's 0 is no limit and it
    // has no stopped rate, so a stop, saved or scheduled, reads as paused.
    let download_stopped =
        config.bandwidth.download_bps == Some(0) || download_block.speed_limit_in_force == Some(0);
    // NZBGet has no word for a speed test, so a speed test's hold reads as
    // DownloadPaused, the same as a manual pause.
    let download_paused = ctx.handle.is_globally_paused() || download_stopped;
    let quota_reached = matches!(
        download_block.kind,
        weaver_server_core::DownloadBlockKind::EgressQuota
            | weaver_server_core::DownloadBlockKind::ServerQuota
    );
    // NZBGet reports no limit as 0; a stop is no limit beyond the pause.
    let download_limit = config.bandwidth.download_bps.unwrap_or(0);
    let arr_download_limit = download_limit.min(i32::MAX as u64);
    let scan_paused = config.watch_folder.scanning_paused;
    let news_servers = config
        .servers
        .iter()
        .map(|server| {
            json!({
                "ID": server.id,
                "Active": server.active,
            })
        })
        .collect::<Vec<_>>();
    drop(config);
    let free_disk = ctx.free_disk_space_bytes();
    // "Article cache" maps to weaver's in-flight decoded/buffered article
    // bytes: queued for decode, being decoded, and buffered for write.
    let article_cache = metrics
        .decode_pending_bytes
        .saturating_add(metrics.decode_active_bytes)
        .saturating_add(metrics.write_buffered_bytes);
    let thread_count = metrics.articles_in_flight;
    let (remaining_lo, remaining_hi) = size_parts(remaining);
    let (forced_lo, forced_hi) = size_parts(forced);
    let (downloaded_lo, downloaded_hi) = size_parts(session_downloaded);
    let (rate_lo, rate_hi) = size_parts(download_rate);
    let (average_lo, average_hi) = size_parts(average_rate);
    let (free_disk_lo, free_disk_hi) = size_parts(free_disk);
    let (article_cache_lo, article_cache_hi) = size_parts(article_cache);
    let resume_time = ctx.scheduled_resume.resume_at().await;
    let db = ctx.db.clone();
    let queue_script_count = tokio::task::spawn_blocking(move || db.queue_script_count())
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or(0);

    Ok(json!({
        "RemainingSizeLo": remaining_lo,
        "RemainingSizeHi": remaining_hi,
        "RemainingSizeMB": bytes_to_mib(remaining),
        "ForcedSizeLo": forced_lo,
        "ForcedSizeHi": forced_hi,
        "ForcedSizeMB": bytes_to_mib(forced),
        "DownloadedSizeLo": downloaded_lo,
        "DownloadedSizeHi": downloaded_hi,
        "DownloadedSizeMB": bytes_to_mib(session_downloaded),
        "ArticleCacheLo": article_cache_lo,
        "ArticleCacheHi": article_cache_hi,
        "ArticleCacheMB": bytes_to_mib(article_cache),
        "DownloadRate": arr_download_rate,
        "DownloadRateLo": rate_lo,
        "DownloadRateHi": rate_hi,
        "AverageDownloadRate": arr_average_rate,
        "AverageDownloadRateLo": average_lo,
        "AverageDownloadRateHi": average_hi,
        "DownloadLimit": arr_download_limit,
        "ThreadCount": thread_count,
        "ParJobCount": post_job_count,
        "PostJobCount": post_job_count,
        "UrlCount": 0,
        "UpTimeSec": uptime_secs,
        "DownloadTimeSec": ctx.handle.download_time().as_secs(),
        "ServerTime": unix_now_secs(),
        "ResumeTime": resume_time,
        "ServerPaused": download_paused,
        "DownloadPaused": download_paused,
        "Download2Paused": download_paused,
        // A stopped instance moves nothing, as a paused NZBGet stands by.
        "ServerStandBy": !any_active || download_stopped,
        "PostPaused": ctx.handle.is_post_processing_paused(),
        "ScanPaused": scan_paused,
        "QuotaReached": quota_reached,
        "FeedActive": false,
        "QueueScriptCount": queue_script_count,
        "NewsServers": news_servers,
        "FreeDiskSpaceLo": free_disk_lo,
        "FreeDiskSpaceHi": free_disk_hi,
        "FreeDiskSpaceMB": bytes_to_mib(free_disk),
    }))
}

// `status()` and `listgroups` classify rows in place, so they need the check
// on a bare state.
fn queue_item_state_in_post_processing(state: QueueItemState) -> bool {
    matches!(
        state,
        QueueItemState::Checking
            | QueueItemState::Verifying
            | QueueItemState::Repairing
            | QueueItemState::Extracting
            | QueueItemState::Finalizing
            | QueueItemState::PostProcessing
    )
}

// How many groups `listgroups` reads under the queue lock at a time.
const GROUP_CHUNK: usize = 256;

// The database reads `listgroups` has made in this process, for the tests
// that hold it to one read however many groups it lists.
#[cfg(test)]
pub(super) static LISTGROUPS_DB_READS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

// The groups `listgroups` answers with: the ids of every queue row still
// downloading or post-processing, in queue order, read without copying a
// row, and when each post-processing one began.
struct GroupListing {
    ids: Vec<JobId>,
    post_started: HashMap<u64, i64>,
}

async fn group_listing(ctx: &NzbgetFacadeContext) -> GroupListing {
    let (ids, post_ids) = ctx.queue.read_queue(|inner| {
        let mut ids = Vec::with_capacity(inner.jobs.len());
        let mut post_ids = Vec::new();
        for row in &inner.jobs {
            let view = row.view(&inner.globals);
            let state = queue_item_state(QueueStateFacts::of_view(&view));
            if matches!(state, QueueItemState::Completed | QueueItemState::Failed) {
                continue;
            }
            if queue_item_state_in_post_processing(state) {
                post_ids.push(row.id.0);
            }
            ids.push(row.id);
        }
        (ids, post_ids)
    });
    GroupListing {
        ids,
        post_started: post_started_at(ctx, post_ids).await,
    }
}

// The groups for `ids`. The rows are copied under the lock and the groups
// built after it is released; a job that left the queue or finished since
// the listing is skipped.
fn group_chunk(
    ctx: &NzbgetFacadeContext,
    ids: &[JobId],
    post_started: &HashMap<u64, i64>,
    scope: CallerScope,
) -> Vec<Value> {
    let jobs = ctx.queue.read_queue(|inner| {
        ids.iter()
            .filter_map(|id| inner.row(*id))
            .map(|row| row.view(&inner.globals).list_info())
            .collect::<Vec<_>>()
    });
    jobs.iter()
        .filter_map(|job| {
            let mut item = queue_item_from_job(job);
            item.attributes
                .extend(rss_link_parameters(ctx, scope, &item.rss_link));
            (!matches!(
                item.state,
                QueueItemState::Completed | QueueItemState::Failed
            ))
            .then(|| {
                nzbget_group(
                    &item,
                    &reported_category(job.category.as_deref(), &job.metadata),
                    nzbget_priority(&job.metadata),
                    post_started.get(&item.id).copied(),
                )
            })
        })
        .collect()
}

async fn listgroups(ctx: &NzbgetFacadeContext, scope: CallerScope) -> Result<Value, RpcError> {
    let listing = group_listing(ctx).await;
    Ok(Value::Array(
        listing
            .ids
            .chunks(GROUP_CHUNK)
            .flat_map(|ids| group_chunk(ctx, ids, &listing.post_started, scope))
            .collect(),
    ))
}

// The Parameters an RSS job's item link and id add for this caller: the
// opened values for an admin, none for anyone else. The core owner
// decides; a job with neither costs nothing.
fn rss_link_parameters(
    ctx: &NzbgetFacadeContext,
    scope: CallerScope,
    link: &[(String, String)],
) -> Vec<Attribute> {
    if link.is_empty() {
        return Vec::new();
    }
    ctx.db
        .rss_link_attributes(link, scope)
        .into_iter()
        .map(|(key, value)| Attribute { key, value })
        .collect()
}

// `listgroups` over JSON-RPC: NZBGet has no paging for it, so the answer is
// every group, written a chunk at a time as the client reads it. No chunk
// holds the queue lock while it is serialised or sent.
async fn listgroups_response(ctx: &NzbgetFacadeContext, id: Value, scope: CallerScope) -> Response {
    use tokio::io::AsyncWriteExt as _;

    let listing = group_listing(ctx).await;
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let ctx = ctx.clone();
    tokio::spawn(async move {
        let mut buf = Vec::with_capacity(GROUP_CHUNK * 1024);
        buf.extend_from_slice(br#"{"version":"1.1","id":"#);
        let _ = weaver_json::append(&mut buf, &id);
        buf.extend_from_slice(br#","result":["#);
        let mut first = true;
        for ids in listing.ids.chunks(GROUP_CHUNK) {
            for group in group_chunk(&ctx, ids, &listing.post_started, scope) {
                if !first {
                    buf.push(b',');
                }
                first = false;
                let _ = weaver_json::append(&mut buf, &group);
            }
            // The client went away; nothing is left to send it.
            if writer.write_all(&buf).await.is_err() {
                return;
            }
            buf.clear();
        }
        buf.extend_from_slice(b"]}");
        let _ = writer.write_all(&buf).await;
    });
    (
        [(header::CONTENT_TYPE, "application/json")],
        axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(reader)),
    )
        .into_response()
}

// Events that mark a job's post-processing under way.
const POST_START_KINDS: &[EventKind] = &[
    EventKind::JobVerificationStarted,
    EventKind::VerificationStarted,
    EventKind::RepairStarted,
    EventKind::ExtractionReady,
    EventKind::MoveToCompleteStarted,
];

// When each of `ids` began post-processing, in epoch milliseconds: the
// earliest post-stage event recorded for it. A job with none is left out.
async fn post_started_at(ctx: &NzbgetFacadeContext, ids: Vec<u64>) -> HashMap<u64, i64> {
    if ids.is_empty() {
        return HashMap::new();
    }
    #[cfg(test)]
    LISTGROUPS_DB_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let db = ctx.db.clone();
    let bounds =
        tokio::task::spawn_blocking(move || db.get_job_event_stage_bounds(&ids, POST_START_KINDS))
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
    bounds
        .into_iter()
        .filter_map(|(id, kinds)| {
            kinds
                .iter()
                .map(|(_, first_ts, _)| *first_ts)
                .min()
                .map(|start| (id, start))
        })
        .collect()
}

fn nzbget_group(
    item: &QueueItem,
    category: &str,
    priority: i64,
    post_started_at: Option<i64>,
) -> Value {
    // NZBGet counts its paused files in the remaining size and again in the
    // paused size, so a client reads what is still to come as the one less
    // the other. The recovery held back until a loss asks for it is
    // Weaver's paused files; a paused job pauses all of it. Every figure is
    // in the post's declared bytes, so the file size is what was done plus
    // what remains.
    let total = item.total_bytes;
    let wanted = item.wanted_bytes.min(total);
    let still = item.remaining_bytes.min(wanted);
    let held_back = total - wanted;
    let remaining = still + held_back;
    let downloaded = wanted - still;
    let paused = if item.state == QueueItemState::Paused {
        remaining
    } else {
        held_back
    };
    let (file_lo, file_hi) = size_parts(total);
    let (remaining_lo, remaining_hi) = size_parts(remaining);
    let (paused_lo, paused_hi) = size_parts(paused);
    let (downloaded_lo, downloaded_hi) = size_parts(downloaded);
    let output_dir = item.output_dir.clone().unwrap_or_default();
    let post_info = post_progress_info(item, post_started_at);
    let critical_health = critical_health(item);
    let release_name = release_name(&item.original_title, &item.name);

    let mut group = json!({
        "FirstID": item.id,
        "LastID": item.id,
        "NZBID": item.id,
        "Name": release_name,
        "NZBName": release_name,
        "NZBNicename": item.display_title,
        "Kind": "NZB",
        "URL": "",
        "NZBFilename": release_name,
        "DestDir": output_dir,
        "FinalDir": output_dir,
        "Category": category,
        "FileSizeLo": file_lo,
        "FileSizeHi": file_hi,
        "FileSizeMB": bytes_to_mib(total),
        "RemainingSizeLo": remaining_lo,
        "RemainingSizeHi": remaining_hi,
        "RemainingSizeMB": bytes_to_mib(remaining),
        "PausedSizeLo": paused_lo,
        "PausedSizeHi": paused_hi,
        "PausedSizeMB": bytes_to_mib(paused),
        "DownloadedSizeLo": downloaded_lo,
        "DownloadedSizeHi": downloaded_hi,
        "DownloadedSizeMB": bytes_to_mib(downloaded),
    });
    let extension = json!({
        "MinPriority": priority,
        "MaxPriority": priority,
        "MinPostTime": 0,
        "MaxPostTime": 0,
        "ActiveDownloads": active_downloads(item),
        "Status": nzbget_group_status(item),
        "FileCount": item.file_count,
        "RemainingFileCount": item.remaining_file_count,
        "RemainingParCount": item.remaining_par_count,
        "Health": nzbget_health_of(item.total_bytes, item.optional_recovery_bytes, item.failed_bytes),
        "CriticalHealth": critical_health,
        "DupeKey": attribute_value(&item.attributes, "nzbget.dupe_key").unwrap_or_default(),
        "DupeScore": attribute_value(&item.attributes, "nzbget.dupe_score")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0),
        "DupeMode": attribute_value(&item.attributes, "nzbget.dupe_mode")
            .unwrap_or_else(|| DUPE_MODE_SCORE.to_string()),
        "PostInfoText": post_info.text,
        "PostStageProgress": post_info.stage_progress,
        "PostTotalTimeSec": post_info.total_time_sec,
        "PostStageTimeSec": post_info.stage_time_sec,
        "Parameters": response_parameters(item.client_request_id.as_deref(), &item.attributes),
        "ScriptStatuses": [],
        "ServerStats": [],
        "MessageCount": 0,
    });
    merge_json_objects(&mut group, extension);
    group
}

// Merge `extension`'s top-level keys into `base`. Both arguments come from
// `json!` object literals split to stay under the macro recursion limit.
fn merge_json_objects(base: &mut Value, extension: Value) {
    if let (Value::Object(base), Value::Object(extension)) = (base, extension) {
        base.extend(extension);
    }
}

// NZBGet's own default, for a job no client named a mode for.
const DUPE_MODE_SCORE: &str = "SCORE";

// Where a job is in post-processing, as NZBGet names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostStage {
    Queued,
    Verifying,
    Repairing,
    Unpacking,
    Moving,
    Script,
}

impl PostStage {
    const fn of(state: QueueItemState) -> Self {
        match state {
            QueueItemState::Checking | QueueItemState::Verifying => Self::Verifying,
            QueueItemState::Repairing => Self::Repairing,
            QueueItemState::Extracting => Self::Unpacking,
            QueueItemState::Finalizing => Self::Moving,
            QueueItemState::PostProcessing => Self::Script,
            QueueItemState::AwaitingQueueScripts
            | QueueItemState::Queued
            | QueueItemState::Downloading
            | QueueItemState::FetchingRepairData
            | QueueItemState::FinalizingDownload
            | QueueItemState::Completed
            | QueueItemState::Failed
            | QueueItemState::Paused
            | QueueItemState::FetchingMetadata
            | QueueItemState::CheckingFiles
            | QueueItemState::Seeding
            | QueueItemState::Stalled => Self::Queued,
        }
    }

    // `Stage` in the post queue.
    const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Verifying => "VERIFYING_SOURCES",
            Self::Repairing => "REPAIRING",
            Self::Unpacking => "UNPACKING",
            Self::Moving => "MOVING",
            Self::Script => "EXECUTING_SCRIPT",
        }
    }

    // `ScriptStatus` in the post queue. Per-script live state is not kept:
    // results land on the job when the pass finishes.
    const fn script_status(self) -> &'static str {
        match self {
            Self::Script => "RUNNING",
            Self::Queued | Self::Verifying | Self::Repairing | Self::Unpacking | Self::Moving => {
                "QUEUED"
            }
        }
    }

    // What the progress text calls the stage, and the phase its figures come
    // from; None for one with neither.
    const fn progress(self) -> Option<(&'static str, Option<QueuePhase>)> {
        match self {
            Self::Verifying => Some(("Verifying", None)),
            Self::Repairing => Some(("Repairing", Some(QueuePhase::Repairing))),
            Self::Unpacking => Some(("Unpacking", Some(QueuePhase::Extracting))),
            Self::Moving => Some(("Moving", Some(QueuePhase::Moving))),
            Self::Queued | Self::Script => None,
        }
    }
}

struct PostProgressInfo {
    text: String,
    // 0..1000 like NZBGet's PostStageProgress.
    stage_progress: u64,
    total_time_sec: u64,
    stage_time_sec: u64,
}

// Derive NZBGet-style post-processing progress from weaver's phase progress
// entries. Returns "NONE" text when the job is not in a post stage.
// `post_started_at` is when the job's post-processing began, in epoch
// milliseconds: the total time runs from there, the stage time from the
// current stage's start.
fn post_progress_info(item: &QueueItem, post_started_at: Option<i64>) -> PostProgressInfo {
    let Some((label, phase)) = PostStage::of(item.state).progress() else {
        return PostProgressInfo {
            text: "NONE".to_string(),
            stage_progress: 0,
            total_time_sec: 0,
            stage_time_sec: 0,
        };
    };
    // A send to a share is the last stretch of the move, so its figures
    // stand for it once there are any.
    let entry_of = |phase| {
        item.phase_progress
            .iter()
            .find(|entry| entry.phase == phase)
    };
    let progress = phase.and_then(|phase| match phase {
        QueuePhase::Moving => entry_of(QueuePhase::Sending).or_else(|| entry_of(phase)),
        QueuePhase::Downloading
        | QueuePhase::Repairing
        | QueuePhase::Extracting
        | QueuePhase::Sending => entry_of(phase),
    });
    let stage_progress = progress
        .map(|entry| (entry.progress_percent.clamp(0.0, 100.0) * 10.0) as u64)
        .unwrap_or(0);
    let now = unix_now_secs() as f64 * 1000.0;
    let sampled_at = |entry: &QueuePhaseProgress| stage_measured_to(entry, now);
    let stage_time_sec = progress
        .map(|entry| ((sampled_at(entry) - entry.started_at_epoch_ms) / 1000.0).max(0.0) as u64)
        .unwrap_or(0);
    let text = match progress {
        Some(entry) if entry.progress_percent > 0.0 => {
            format!("{label} ({:.0}%)", entry.progress_percent.clamp(0.0, 100.0))
        }
        _ => label.to_string(),
    };
    // Measured to the same moment as the stage time, so the total never
    // reads less than the stage it contains.
    let observed_at = progress.map_or(now, sampled_at);
    let total_time_sec = post_started_at
        .map(|start| ((observed_at - start as f64) / 1000.0).max(0.0) as u64)
        .unwrap_or(0)
        .max(stage_time_sec);
    PostProgressInfo {
        text,
        stage_progress,
        total_time_sec,
        stage_time_sec,
    }
}

// NZBGet's CriticalHealth: the health floor below which the download cannot
// be repaired, as NZBGet reports it: the recovery must cover the loss and
// still leave itself enough blocks, so the floor is (size - 2 x recovery) /
// (size - recovery). A job with no recovery reports 1000; one with any
// recovery never does.
fn critical_health(item: &QueueItem) -> u64 {
    critical_health_of(item.total_bytes, item.optional_recovery_bytes)
}

// The moment a stage is measured to: its last sample. One with no byte
// total, such as a repair, is never sampled, so it is measured to `now`.
fn stage_measured_to(entry: &QueuePhaseProgress, now: f64) -> f64 {
    if entry.total_bytes > 0.0 {
        entry.updated_at_epoch_ms
    } else {
        now
    }
}

// NZBGet's Health: the share of the non-recovery bytes that arrived, as
// NZBGet's CalcHealth weighs it. A job that lost anything never reads 1000.
// `failed_bytes` is already the non-recovery loss.
fn nzbget_health_of(total_bytes: u64, optional_recovery_bytes: u64, failed_bytes: u64) -> u32 {
    if failed_bytes == 0 || total_bytes <= optional_recovery_bytes {
        return 1000;
    }
    let size = total_bytes - optional_recovery_bytes;
    let health = size.saturating_sub(failed_bytes) * 1000 / size;
    health.min(999) as u32
}

fn critical_health_of(total_bytes: u64, optional_recovery_bytes: u64) -> u64 {
    if total_bytes == 0 {
        return 1000;
    }
    if optional_recovery_bytes.saturating_mul(2) > total_bytes {
        return 0;
    }
    let critical = (total_bytes - optional_recovery_bytes * 2) * 1000
        / (total_bytes - optional_recovery_bytes);
    if optional_recovery_bytes > 0 {
        critical.min(999)
    } else {
        critical
    }
}

fn attribute_value(attributes: &[Attribute], key: &str) -> Option<String> {
    attributes
        .iter()
        .find(|attribute| attribute.key.eq_ignore_ascii_case(key))
        .map(|attribute| attribute.value.clone())
}

async fn history(
    ctx: &NzbgetFacadeContext,
    params: Option<Value>,
    scope: CallerScope,
) -> Result<Value, RpcError> {
    // history(Hidden): rows a client removed with HistoryDelete are listed
    // only when the first parameter is true.
    let include_hidden = optional_bool_param(&positional_params(params)?, 0)?.unwrap_or(false);
    // The queue's finished rows, copied, and the in-memory history, shared,
    // under one queue lock: history is replaced under that lock, so a job
    // moving from the queue into history is listed exactly once.
    let (finished_rows, history_rows) = ctx
        .queue
        .read_queue(|inner| (ended_queue_jobs(inner), ctx.queue.history_rows()));
    let terminal_items = finished_rows
        .iter()
        .chain(history_rows.iter())
        .map(|job| {
            (
                queue_item_from_job(job),
                reported_category(job.category.as_deref(), &job.metadata),
                job.failure_cause,
            )
        })
        .filter(|(item, _, _)| {
            matches!(
                item.state,
                QueueItemState::Completed | QueueItemState::Failed
            )
        })
        .collect::<Vec<_>>();
    let terminal_ids = terminal_items
        .iter()
        .map(|(item, _, _)| item.id)
        .collect::<Vec<_>>();
    // Read before the rows: a parse of them is kept only if no edit lands
    // in between.
    let read_at = ctx.history_cache.lock().await.edits();
    let db = ctx.db.clone();
    let (rows, facade_states) = tokio::task::spawn_blocking(move || {
        // A row a HistoryDelete hid leaves this listing only; Weaver's own
        // history still shows it.
        let rows = db.list_job_history(&HistoryFilter {
            limit: Some(1000),
            nzbget_shown_only: !include_hidden,
            attributes: true,
            ..HistoryFilter::default()
        })?;
        let ids = rows
            .iter()
            .map(|row| row.job_id)
            .chain(terminal_ids)
            .collect::<Vec<_>>();
        let states = db.nzbget_history_states(&ids)?;
        Ok::<_, weaver_server_core::StateError>((rows, states))
    })
    .await
    .map_err(|error| RpcError::invalid_parameter(format!("history unavailable: {error}")))?
    .map_err(|error| RpcError::invalid_parameter(format!("history unavailable: {error}")))?;
    // A hidden row still shadows its in-memory terminal job below.
    let persisted_ids = facade_states.keys().copied().collect::<HashSet<_>>();
    let is_hidden = |job_id: u64| facade_states.get(&job_id).is_some_and(|state| state.hidden);
    let db = ctx.db.clone();
    let history_job_ids = rows.iter().map(|row| row.job_id).collect::<Vec<_>>();
    let post_processing_results =
        tokio::task::spawn_blocking(move || db.job_post_processing_results_many(&history_job_ids))
            .await
            .map_err(|error| RpcError::invalid_parameter(format!("history unavailable: {error}")))?
            .map_err(|error| {
                RpcError::invalid_parameter(format!("history unavailable: {error}"))
            })?;
    let ids: Vec<u64> = terminal_items
        .iter()
        .map(|(item, _, _)| item.id)
        .chain(rows.iter().map(|row| row.job_id))
        .collect();
    let db = ctx.db.clone();
    let stage_bounds = tokio::task::spawn_blocking(move || {
        db.get_job_event_stage_bounds(&ids, HISTORY_STAGE_KINDS)
    })
    .await
    .map_err(|error| RpcError::invalid_parameter(format!("history unavailable: {error}")))?
    .unwrap_or_default();

    let mut seen_terminal_ids = HashSet::with_capacity(terminal_items.len());
    let mut items = terminal_items
        .iter()
        .filter(|(item, _, _)| {
            !persisted_ids.contains(&item.id) && seen_terminal_ids.insert(item.id)
        })
        .map(|(item, category, cause)| {
            let link = rss_link_parameters(ctx, scope, &item.rss_link);
            let shown;
            let item = if link.is_empty() {
                item
            } else {
                let mut with_link = item.clone();
                with_link.attributes.extend(link);
                shown = with_link;
                &shown
            };
            nzbget_history_queue_item(
                item,
                category,
                *cause,
                history_timings(stage_bounds.get(&item.id)),
            )
        })
        .collect::<Vec<_>>();

    // DB-row-derived entries are the immutable-parse path: a history row's
    // `completed_at` never changes once written, so memoize the PARSED
    // `HistoryItem` by job id and reuse it on a hit instead of re-running
    // `history_item_from_row` (metadata parse + title derivation) for up to 1000
    // rows every poll. The final entry still merges FRESH per-poll stage
    // timings (from `job_events`, which a reprocess can append to without
    // touching `completed_at`), so it is never served stale. The in-memory
    // terminal QueueItem fallbacks above are emitted only until their durable
    // row is visible and are rebuilt every call because they are not immutable.
    {
        let mut cache = ctx.history_cache.lock().await;
        // Simple bound: a long-running server accumulates one entry per
        // historical job id ever polled, so drop everything once it grows
        // past a generous ceiling rather than tracking per-entry recency.
        cache.bound();
        for row in &rows {
            let cached = cache.get(row.job_id, row.completed_at);
            let mut item = cached.unwrap_or_else(|| {
                let item = history_item_from_row(row, None);
                cache.store(read_at, row.job_id, row.completed_at, &item);
                item
            });
            // The cache keeps the link sealed; this caller's view is added
            // to this answer alone.
            item.attributes
                .extend(rss_link_parameters(ctx, scope, &item.rss_link));
            let category = reported_category(row.category.as_deref(), &row.metadata);
            let mut entry = nzbget_history_item(
                &item,
                &category,
                row.failure_code(),
                history_timings(stage_bounds.get(&row.job_id)),
            );
            // NZBGet lists a history entry kept only for duplicate checks
            // with Kind DUP.
            if is_hidden(row.job_id)
                && let Some(object) = entry.as_object_mut()
            {
                object.insert("Kind", json!("DUP"));
            }
            if let Some(mark) = facade_states.get(&row.job_id).and_then(|state| state.mark)
                && let Some(object) = entry.as_object_mut()
            {
                // The per-stage fields keep what happened; the mark only
                // changes MarkStatus and the compound Status.
                let status = match mark {
                    NzbgetMarkStatus::Bad => HistoryStatusWord::FailureBad,
                    NzbgetMarkStatus::Good => HistoryStatusWord::SuccessGood,
                    NzbgetMarkStatus::Success => HistoryStatusWord::SuccessMark,
                };
                object.insert("MarkStatus", json!(mark.as_str()));
                object.insert("Status", json!(status));
            }
            items.push(entry);
        }
    }
    for item in &mut items {
        let Some(job_id) = item.get("NZBID").and_then(Value::as_u64) else {
            continue;
        };
        let Some(scripts) = post_processing_results.get(&job_id) else {
            continue;
        };
        // NZBGet reports one (name, status) pair per post-processing script
        // plus a rollup derived from those pairs.
        let statuses = nzbget_post_processing_scripts(scripts)
            .map(|script| {
                json!({
                    "Name": script.label(),
                    "Status": nzbget_script_status(script.status),
                })
            })
            .collect::<Vec<_>>();
        let script_status = nzbget_script_rollup(scripts);
        if let Some(object) = item.as_object_mut() {
            object.insert("ScriptStatus", json!(script_status));
            object.insert("ScriptStatuses", json!(statuses));
        }
    }
    Ok(Value::Array(items))
}

// How one stage of a finished job went. The variants are NZBGet's words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StageStatus {
    None,
    Success,
    Failure,
}

impl ToJson for StageStatus {
    fn to_json(&self) -> Value {
        Value::from(match self {
            Self::None => "NONE",
            Self::Success => "SUCCESS",
            Self::Failure => "FAILURE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnpackStatus {
    None,
    Success,
    Failure,
    Password,
    Space,
}

impl ToJson for UnpackStatus {
    fn to_json(&self) -> Value {
        Value::from(match self {
            Self::None => "NONE",
            Self::Success => "SUCCESS",
            Self::Failure => "FAILURE",
            Self::Password => "PASSWORD",
            Self::Space => "SPACE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeleteStatus {
    None,
    Manual,
    Dupe,
    Health,
}

impl ToJson for DeleteStatus {
    fn to_json(&self) -> Value {
        Value::from(match self {
            Self::None => "NONE",
            Self::Manual => "MANUAL",
            Self::Dupe => "DUPE",
            Self::Health => "HEALTH",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HistoryStatusWord {
    None,
    SuccessAll,
    DeletedDupe,
    DeletedManual,
    DeletedHealth,
    FailurePar,
    FailureUnpack,
    FailureMove,
    FailureBad,
    SuccessGood,
    SuccessMark,
}

impl ToJson for HistoryStatusWord {
    fn to_json(&self) -> Value {
        Value::from(match self {
            Self::None => "NONE",
            Self::SuccessAll => "SUCCESS/ALL",
            Self::DeletedDupe => "DELETED/DUPE",
            Self::DeletedManual => "DELETED/MANUAL",
            Self::DeletedHealth => "DELETED/HEALTH",
            Self::FailurePar => "FAILURE/PAR",
            Self::FailureUnpack => "FAILURE/UNPACK",
            Self::FailureMove => "FAILURE/MOVE",
            Self::FailureBad => "FAILURE/BAD",
            Self::SuccessGood => "SUCCESS/GOOD",
            Self::SuccessMark => "SUCCESS/MARK",
        })
    }
}

struct HistoryStatuses {
    par: StageStatus,
    unpack: UnpackStatus,
    mv: StageStatus,
    script: StageStatus,
    delete: DeleteStatus,
    // Compound NZBGet v13+ status like "SUCCESS/ALL" or "DELETED/MANUAL".
    // Sonarr/Radarr ignore this and use the granular fields; nzb360 renders
    // the compound form.
    status: HistoryStatusWord,
}

const NO_STATUSES: HistoryStatuses = HistoryStatuses {
    par: StageStatus::None,
    unpack: UnpackStatus::None,
    mv: StageStatus::None,
    script: StageStatus::None,
    delete: DeleteStatus::None,
    status: HistoryStatusWord::None,
};

// The cause a failed job is answered for: one that kept none is unrecorded.
fn failed_for(failed: bool, cause: Option<JobFailureCode>) -> Option<JobFailureCode> {
    failed.then(|| cause.unwrap_or(JobFailureCode::Unrecorded))
}

// `failure` is None for a job that succeeded. Each cause sets the one
// field NZBGet itself sets for that cause, so clients that judge history from
// the per-stage fields (repair failures, bad passwords and unpack errors fail
// the download; a full disk or a failed move only warns) read the same result.
fn history_statuses(cancelled: bool, failure: Option<JobFailureCode>) -> HistoryStatuses {
    if cancelled {
        // A job removed as a duplicate reports DUPE, any other removal MANUAL.
        if failure == Some(JobFailureCode::RemovedAsDuplicate) {
            return HistoryStatuses {
                delete: DeleteStatus::Dupe,
                status: HistoryStatusWord::DeletedDupe,
                ..NO_STATUSES
            };
        }
        return HistoryStatuses {
            delete: DeleteStatus::Manual,
            status: HistoryStatusWord::DeletedManual,
            ..NO_STATUSES
        };
    }
    let Some(failure) = failure else {
        return HistoryStatuses {
            par: StageStatus::Success,
            unpack: UnpackStatus::Success,
            mv: StageStatus::Success,
            // NZBGet reports NONE when no script ran; history() overrides it
            // from the job's stored script results.
            script: StageStatus::None,
            delete: DeleteStatus::None,
            status: HistoryStatusWord::SuccessAll,
        };
    };
    match failure {
        JobFailureCode::RepairFailed => HistoryStatuses {
            par: StageStatus::Failure,
            status: HistoryStatusWord::FailurePar,
            ..NO_STATUSES
        },
        JobFailureCode::PasswordRequired => HistoryStatuses {
            unpack: UnpackStatus::Password,
            status: HistoryStatusWord::FailureUnpack,
            ..NO_STATUSES
        },
        JobFailureCode::DiskFull => HistoryStatuses {
            unpack: UnpackStatus::Space,
            status: HistoryStatusWord::FailureUnpack,
            ..NO_STATUSES
        },
        JobFailureCode::ArchiveUnreadable
        | JobFailureCode::FilesDamaged
        | JobFailureCode::ExtractionLimit
        | JobFailureCode::ExtractionDeadline
        | JobFailureCode::MemoryLimit
        | JobFailureCode::UnwantedContent
        | JobFailureCode::DiskError
        | JobFailureCode::Internal => HistoryStatuses {
            unpack: UnpackStatus::Failure,
            status: HistoryStatusWord::FailureUnpack,
            ..NO_STATUSES
        },
        JobFailureCode::MoveFailed
        | JobFailureCode::NameRefused
        | JobFailureCode::UnsafeDelivery
        | JobFailureCode::ShareSendFailed => HistoryStatuses {
            mv: StageStatus::Failure,
            status: HistoryStatusWord::FailureMove,
            ..NO_STATUSES
        },
        JobFailureCode::Shutdown
        | JobFailureCode::MissingArticles
        | JobFailureCode::ServersUnavailable
        | JobFailureCode::CorruptArticles
        | JobFailureCode::OutOfMemory
        | JobFailureCode::NzbUnreadable
        | JobFailureCode::ScriptMarkedBad
        | JobFailureCode::ScriptsFailed
        | JobFailureCode::StoreUnavailable
        | JobFailureCode::TorrentFailed
        | JobFailureCode::TorrentMetadataMissing
        | JobFailureCode::TorrentInvalid
        | JobFailureCode::TorrentConflict
        | JobFailureCode::TorrentFolderUnusable
        | JobFailureCode::TorrentTrackerFailed
        | JobFailureCode::TorrentNoRoute
        | JobFailureCode::TorrentSessionFailed
        | JobFailureCode::SecretUnreadable
        | JobFailureCode::OperatorCancelled
        | JobFailureCode::Cancelled
        | JobFailureCode::Unrecorded
        | JobFailureCode::Unclassified => HistoryStatuses {
            delete: DeleteStatus::Health,
            status: HistoryStatusWord::DeletedHealth,
            ..NO_STATUSES
        },
        JobFailureCode::RemovedAsDuplicate => HistoryStatuses {
            delete: DeleteStatus::Dupe,
            status: HistoryStatusWord::DeletedDupe,
            ..NO_STATUSES
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn nzbget_history_entry(
    id: u64,
    name: &str,
    category: &str,
    total_bytes: u64,
    output_dir: &str,
    history_time: i64,
    statuses: HistoryStatuses,
    timings: HistoryTimings,
    health: u32,
    critical_health: u64,
    message: &str,
    client_request_id: Option<&str>,
    attributes: &[Attribute],
) -> Value {
    let (file_lo, file_hi) = size_parts(total_bytes);
    json!({
        "ID": id,
        "NZBID": id,
        "Kind": "NZB",
        "URL": "",
        "Name": name,
        "NZBName": name,
        "NZBNicename": name,
        "NZBFilename": name,
        "Category": category,
        "FileSizeLo": file_lo,
        "FileSizeHi": file_hi,
        "FileSizeMB": bytes_to_mib(total_bytes),
        "DestDir": output_dir,
        "FinalDir": output_dir,
        "HistoryTime": history_time,
        "DownloadTimeSec": timings.download_sec,
        "ParTimeSec": timings.par_sec,
        "RepairTimeSec": timings.repair_sec,
        "UnpackTimeSec": timings.unpack_sec,
        "PostTotalTimeSec": timings.post_total_sec,
        "ParStatus": statuses.par,
        "UnpackStatus": statuses.unpack,
        "MoveStatus": statuses.mv,
        "ScriptStatus": statuses.script,
        "DeleteStatus": statuses.delete,
        "MarkStatus": "NONE",
        "UrlStatus": "NONE",
        "Status": statuses.status,
        "Health": health,
        "CriticalHealth": critical_health,
        "Deleted": statuses.delete != DeleteStatus::None,
        "DupeKey": attribute_value(attributes, "nzbget.dupe_key").unwrap_or_default(),
        "DupeScore": attribute_value(attributes, "nzbget.dupe_score")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0),
        "DupeMode": attribute_value(attributes, "nzbget.dupe_mode")
            .unwrap_or_else(|| DUPE_MODE_SCORE.to_string()),
        "RetryData": false,
        "Message": message,
        "MessageCount": 0,
        "Parameters": response_parameters(client_request_id, attributes),
        "ScriptStatuses": [],
        "ServerStats": [],
    })
}

fn nzbget_history_item(
    item: &weaver_server_api::HistoryItem,
    category: &str,
    cause: Option<JobFailureCode>,
    timings: HistoryTimings,
) -> Value {
    let cancelled = item
        .attention
        .as_ref()
        .is_some_and(|attention| attention.code == AttentionCode::Cancelled);
    let failed = item.state == QueueItemState::Failed && !cancelled;
    nzbget_history_entry(
        item.id,
        release_name(&item.original_title, &item.name),
        category,
        item.total_bytes,
        &item.output_dir.clone().unwrap_or_default(),
        item.completed_at.as_second(),
        history_statuses(
            cancelled,
            if cancelled {
                cause
            } else {
                failed_for(failed, cause)
            },
        ),
        timings,
        nzbget_health_of(
            item.total_bytes,
            item.optional_recovery_bytes,
            item.failed_bytes,
        ),
        critical_health_of(item.total_bytes, item.optional_recovery_bytes),
        &item.error.clone().unwrap_or_default(),
        item.client_request_id.as_deref(),
        &item.attributes,
    )
}

fn nzbget_history_queue_item(
    item: &QueueItem,
    category: &str,
    cause: Option<JobFailureCode>,
    timings: HistoryTimings,
) -> Value {
    let failed = item.state == QueueItemState::Failed;
    nzbget_history_entry(
        item.id,
        release_name(&item.original_title, &item.name),
        category,
        item.total_bytes,
        &item.output_dir.clone().unwrap_or_default(),
        // Stable per-poll timestamp. Using unix_now_secs() here made HistoryTime
        // advance on every poll (perpetually "newest", re-firing change
        // detection) and then jump backward once the row moved to DB history.
        // created_at is stable and never later than the eventual completed_at.
        item.created_at.as_second(),
        history_statuses(false, failed_for(failed, cause)),
        timings,
        nzbget_health_of(
            item.total_bytes,
            item.optional_recovery_bytes,
            item.failed_bytes,
        ),
        critical_health_of(item.total_bytes, item.optional_recovery_bytes),
        &item.error.clone().unwrap_or_default(),
        item.client_request_id.as_deref(),
        &item.attributes,
    )
}

async fn config(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    let config = ctx.config.read().await;
    let main_dir = config.data_dir.clone();
    let dest_dir = config.complete_dir();
    let mut entries = vec![
        config_entry("KeepHistory", "7"),
        config_entry("MainDir", &main_dir),
        config_entry("DestDir", &dest_dir),
        config_entry("AppendCategoryDir", "yes"),
    ];

    let raw_categories = if config.categories.is_empty() {
        ["tv", "Movies", "Music", "Books", "Prowlarr"]
            .into_iter()
            .map(|name| {
                (
                    name.to_string(),
                    category_dest_dir(&dest_dir, name),
                    String::new(),
                )
            })
            .collect::<Vec<_>>()
    } else {
        config
            .categories
            .iter()
            .map(|category| {
                (
                    category.name.clone(),
                    category
                        .dest_dir
                        .clone()
                        .unwrap_or_else(|| category_dest_dir(&dest_dir, &category.name)),
                    category.aliases.clone(),
                )
            })
            .collect::<Vec<_>>()
    };
    let categories = nzbget_config_categories(raw_categories);
    // Script entries are left out: Sonarr and Radarr never read them.
    for (index, (name, dest_dir, aliases)) in categories.iter().enumerate() {
        let prefix = format!("Category{}.", index + 1);
        entries.push(config_entry(&format!("{prefix}Name"), name));
        entries.push(config_entry(&format!("{prefix}DestDir"), dest_dir));
        entries.push(config_entry(&format!("{prefix}Unpack"), "yes"));
        entries.push(config_entry(&format!("{prefix}Aliases"), aliases));
    }

    // Expose weaver's RSS feeds as sequential NZBGet FeedN entries (Feed1..N).
    // NZBGet numbers feed sections contiguously; weaver's db ids are not
    // contiguous after a feed is deleted, so a client enumerating Feed1, Feed2…
    // would stop at the first gap and never see later feeds. viewfeed resolves
    // the same 1-based number back to the db id. The feed URL is deliberately
    // NOT emitted: it embeds the site's API key and config/loadconfig are
    // reachable with a read-scoped key.
    let db = ctx.db.clone();
    let mut feeds = tokio::task::spawn_blocking(move || db.list_rss_feeds())
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("config unavailable: {error}")))?
        .unwrap_or_default();
    feeds.sort_by_key(|feed| feed.id);
    for (index, feed) in feeds.iter().enumerate() {
        let prefix = format!("Feed{}.", index + 1);
        entries.push(config_entry(&format!("{prefix}Name"), &feed.name));
        entries.push(config_entry(
            &format!("{prefix}Interval"),
            &(feed.poll_interval_secs / 60).to_string(),
        ));
    }

    Ok(Value::Array(entries))
}

fn nzbget_config_categories(
    raw_categories: Vec<(String, String, String)>,
) -> Vec<(String, String, String)> {
    let mut categories = Vec::new();
    let mut seen_names = HashSet::new();

    for (name, dest_dir, aliases) in raw_categories {
        push_nzbget_config_category(
            &mut categories,
            &mut seen_names,
            name.clone(),
            dest_dir.clone(),
            aliases.clone(),
        );

        let lowercase_name = name.to_ascii_lowercase();
        if lowercase_name != name {
            push_nzbget_config_category(
                &mut categories,
                &mut seen_names,
                lowercase_name,
                dest_dir.clone(),
                String::new(),
            );
        }

        for alias in aliases.split(',').map(str::trim) {
            if alias.is_empty() || alias.contains('*') || alias.contains('?') {
                continue;
            }
            push_nzbget_config_category(
                &mut categories,
                &mut seen_names,
                alias.to_string(),
                dest_dir.clone(),
                String::new(),
            );
        }
    }

    categories
}

fn push_nzbget_config_category(
    categories: &mut Vec<(String, String, String)>,
    seen_names: &mut HashSet<String>,
    name: String,
    dest_dir: String,
    aliases: String,
) {
    if seen_names.insert(name.clone()) {
        categories.push((name, dest_dir, aliases));
    }
}

struct EditQueueRequest {
    command: String,
    param: String,
    // Legacy 4-arg shape's integer Offset argument (nzb360 puts the
    // GroupMoveOffset delta here); 0 when absent.
    offset: i64,
    ids: Vec<JobId>,
}

// Parse both editqueue signatures:
// - pre-v13 (Sonarr/Radarr): `[Command, Offset, Param, ID, ID, ...]`
// - v13+ (nzb360 and modern clients): `[Command, Param, [IDs]]`
//
// IDs may arrive as trailing scalars, one array, or a mix; all are flattened.
fn parse_editqueue_params(params: Option<Value>) -> Result<EditQueueRequest, RpcError> {
    let params = positional_params(params)?;
    if params.len() < 2 {
        return Err(RpcError::invalid_parameter(
            "editqueue requires a command and at least one id",
        ));
    }
    let command = required_string_param(&params, 0)?;

    let legacy_shape = params.len() >= 4 && params[1].is_number() && params[2].is_string();
    let offset = if legacy_shape {
        params[1].as_i64().unwrap_or(0)
    } else {
        0
    };
    let (param, id_values) = if legacy_shape {
        (
            params[2].as_str().unwrap_or_default().to_string(),
            &params[3..],
        )
    } else if params.len() == 2 {
        // `[Command, [IDs]]` — param omitted entirely.
        (String::new(), &params[1..])
    } else {
        let param = match &params[1] {
            Value::Null => String::new(),
            Value::String(value) => value.clone(),
            Value::Number(value) => value.to_string(),
            other => {
                return Err(RpcError::invalid_parameter(format!(
                    "unsupported editqueue param value: {other}"
                )));
            }
        };
        (param, &params[2..])
    };

    let mut ids = Vec::new();
    for value in id_values {
        match value {
            Value::Array(values) => {
                for value in values {
                    ids.push(parse_job_id_value(value)?);
                }
            }
            other => ids.push(parse_job_id_value(other)?),
        }
    }

    // A single call with an enormous id list (e.g. 100k ids) would otherwise
    // monopolize the orchestrator command loop -- for the per-id commands
    // (pause/resume/delete) every id is a scheduler round-trip. The cap has to
    // clear a legitimate "select all" on a large hoarder queue, so it sits well
    // above any real queue size while still bounding abuse two orders of
    // magnitude below the 100k pathological case. (Reorder is exempt from the
    // round-trip cost regardless: it batches into one `ReorderJobs` command.)
    const MAX_EDITQUEUE_IDS: usize = 10_000;
    if ids.len() > MAX_EDITQUEUE_IDS {
        return Err(RpcError::invalid_parameter(format!(
            "too many ids ({}), max {MAX_EDITQUEUE_IDS}",
            ids.len()
        )));
    }

    Ok(EditQueueRequest {
        command,
        param,
        offset,
        ids,
    })
}

// What an editqueue command asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EditCommand {
    // Recognized, with nothing in Weaver to back it. NZBGet's editqueue
    // reports per-call success as a bool; answering `false` (instead of an
    // "Invalid action" fault) tells clients the action failed without
    // breaking their RPC plumbing.
    Unbacked,
    Sort,
    HoldRecovery,
    Move(GroupMove),
    MoveNextTo { after: bool },
    HistoryDelete,
    Each(JobEdit),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GroupMove {
    Top,
    Bottom,
    Offset,
}

// A command applied to each id of the request in turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JobEdit {
    Pause,
    Resume,
    Delete,
    ParkDelete,
    DupeDelete,
    FinalDelete,
    SetName,
    SetCategory,
    SetPriority,
    SetParameter,
    SetDupeKey,
    SetDupeScore,
    SetDupeMode,
    HistoryFinalDelete,
    HistoryRedownload,
    HistoryProcess,
    HistoryMark(NzbgetMarkStatus),
    HistorySetName,
    HistorySetCategory,
    HistorySetParameter,
}

impl EditCommand {
    // A command by its lowercased name, or none for one NZBGet does not have.
    fn parse(word: &str) -> Option<Self> {
        Some(match word {
            // Weaver has no per-file scheduling surface.
            "filepause" | "fileresume" | "filedelete" | "filesetpriority" | "filemoveoffset"
            | "filemovetop" | "filemovebottom" | "filepauseallpars" | "filepauseextrapars"
            // Duplicate settings on a finished job have nothing left to steer.
            | "historysetdupekey" | "historysetdupescore" | "historysetdupemode" => Self::Unbacked,
            "groupsort" => Self::Sort,
            "grouppauseallpars" | "grouppauseextrapars" => Self::HoldRecovery,
            "groupmovetop" => Self::Move(GroupMove::Top),
            "groupmovebottom" => Self::Move(GroupMove::Bottom),
            "groupmoveoffset" => Self::Move(GroupMove::Offset),
            "groupmovebefore" => Self::MoveNextTo { after: false },
            "groupmoveafter" => Self::MoveNextTo { after: true },
            "historydelete" => Self::HistoryDelete,
            "grouppause" => Self::Each(JobEdit::Pause),
            "groupresume" => Self::Each(JobEdit::Resume),
            "groupdelete" => Self::Each(JobEdit::Delete),
            "groupparkdelete" => Self::Each(JobEdit::ParkDelete),
            "groupdupedelete" => Self::Each(JobEdit::DupeDelete),
            "groupfinaldelete" => Self::Each(JobEdit::FinalDelete),
            "groupsetname" => Self::Each(JobEdit::SetName),
            "groupsetcategory" | "groupapplycategory" => Self::Each(JobEdit::SetCategory),
            "groupsetpriority" => Self::Each(JobEdit::SetPriority),
            "groupsetparameter" => Self::Each(JobEdit::SetParameter),
            "groupsetdupekey" => Self::Each(JobEdit::SetDupeKey),
            "groupsetdupescore" => Self::Each(JobEdit::SetDupeScore),
            "groupsetdupemode" => Self::Each(JobEdit::SetDupeMode),
            "historyfinaldelete" => Self::Each(JobEdit::HistoryFinalDelete),
            // Weaver cannot fetch only the articles that failed, so a retry
            // fetches the job again.
            "historyreturn" | "historyredownload" | "historyretryfailed" => {
                Self::Each(JobEdit::HistoryRedownload)
            }
            "historyprocess" => Self::Each(JobEdit::HistoryProcess),
            "historymarkgood" => Self::Each(JobEdit::HistoryMark(NzbgetMarkStatus::Good)),
            "historymarkbad" => Self::Each(JobEdit::HistoryMark(NzbgetMarkStatus::Bad)),
            "historymarksuccess" => Self::Each(JobEdit::HistoryMark(NzbgetMarkStatus::Success)),
            "historysetname" => Self::Each(JobEdit::HistorySetName),
            "historysetcategory" => Self::Each(JobEdit::HistorySetCategory),
            "historysetparameter" => Self::Each(JobEdit::HistorySetParameter),
            _ => return None,
        })
    }
}

async fn editqueue(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let request = parse_editqueue_params(params)?;
    let word = request.command.to_ascii_lowercase();
    let command = EditCommand::parse(&word);
    // GroupSort with no ids sorts the whole queue.
    if request.ids.is_empty() && command != Some(EditCommand::Sort) {
        return Ok(json!(false));
    }

    // Commands with whole-request semantics are answered before the per-id
    // loop below.
    let edit = match command {
        None => return Err(RpcError::invalid_action(&word)),
        Some(EditCommand::Unbacked) => return Ok(json!(false)),
        Some(EditCommand::Sort) => return sort_groups(ctx, &request).await,
        // Weaver fetches recovery volumes on demand, so "don't download
        // unneeded pars" already holds for every job.
        Some(EditCommand::HoldRecovery) => return Ok(json!(true)),
        Some(EditCommand::Move(to)) => return reorder_groups(ctx, &request, &word, to).await,
        Some(EditCommand::MoveNextTo { after }) => {
            return move_groups_next_to(ctx, &request, after).await;
        }
        Some(EditCommand::HistoryDelete) => return archive_history(ctx, &request).await,
        Some(EditCommand::Each(edit)) => edit,
    };
    if matches!(edit, JobEdit::SetName | JobEdit::HistorySetName) && request.param.trim().is_empty()
    {
        return Ok(json!(false));
    }

    // NZBGet applies an edit to every id it finds and answers true when it
    // found at least one; a missing id holds back none of the others.
    let mut applied = 0usize;
    let mut missing = Vec::new();
    for job_id in request.ids {
        let result = match edit {
            JobEdit::Pause => ctx.handle.pause_job(job_id).await,
            JobEdit::Resume => ctx.handle.resume_job(job_id).await,
            JobEdit::Delete => ctx.handle.cancel_job(job_id).await,
            // A parked job keeps what it downloaded.
            JobEdit::ParkDelete => ctx.handle.cancel_job_keeping_files(job_id).await,
            JobEdit::DupeDelete => delete_as_duplicate(ctx, job_id).await,
            JobEdit::SetName => {
                let update = JobUpdate {
                    name: Some(request.param.trim().to_string()),
                    ..JobUpdate::default()
                };
                ctx.handle.update_job(job_id, update).await
            }
            JobEdit::FinalDelete => group_final_delete(ctx, job_id).await,
            JobEdit::SetCategory => set_job_category(ctx, job_id, &request.param).await,
            JobEdit::SetPriority => set_job_priority(ctx, job_id, &request.param).await,
            JobEdit::SetParameter => {
                let (name, value) = request.param.split_once('=').ok_or_else(|| {
                    RpcError::invalid_parameter("GroupSetParameter expects Name=Value")
                })?;
                // nzb360 sets unpack passwords through this parameter. It maps
                // to weaver's durable password override and stays out of the
                // visible metadata/Parameters listings.
                if name.trim().eq_ignore_ascii_case("*Unpack:Password") {
                    set_job_password(ctx, job_id, value).await
                } else {
                    set_job_parameter(ctx, job_id, name, value).await
                }
            }
            JobEdit::SetDupeKey => {
                set_job_parameter(ctx, job_id, "nzbget.dupe_key", &request.param).await
            }
            JobEdit::SetDupeScore => {
                set_job_parameter(ctx, job_id, "nzbget.dupe_score", &request.param).await
            }
            JobEdit::SetDupeMode => {
                set_job_parameter(ctx, job_id, "nzbget.dupe_mode", &request.param).await
            }
            JobEdit::HistoryFinalDelete => {
                ctx.handle.delete_history(job_id, false).await.map(|_| ())
            }
            JobEdit::HistoryRedownload => ctx.handle.redownload_job(job_id).await,
            JobEdit::HistoryProcess => ctx.handle.reprocess_job(job_id).await,
            JobEdit::HistoryMark(mark) => mark_history(ctx, job_id, mark).await,
            JobEdit::HistorySetName => {
                let update = JobUpdate {
                    name: Some(request.param.trim().to_string()),
                    ..JobUpdate::default()
                };
                update_history(ctx, job_id, update).await
            }
            JobEdit::HistorySetCategory => set_history_category(ctx, job_id, &request.param).await,
            JobEdit::HistorySetParameter => {
                let (name, value) = request.param.split_once('=').ok_or_else(|| {
                    RpcError::invalid_parameter("HistorySetParameter expects Name=Value")
                })?;
                // A finished job's password belongs to the reprocess that
                // uses it, not to its stored parameters.
                if name.trim().eq_ignore_ascii_case("*Unpack:Password") {
                    return Ok(json!(false));
                }
                set_history_parameter(ctx, job_id, name, value).await
            }
        };
        match result {
            Ok(()) => applied += 1,
            Err(SchedulerError::JobNotFound(_)) => missing.push(job_id.0),
            Err(error) => {
                return Err(RpcError::invalid_parameter(format!(
                    "{} failed: {error}",
                    request.command
                )));
            }
        }
    }
    if !missing.is_empty() {
        tracing::debug!(
            command = %request.command,
            applied,
            ?missing,
            "editqueue named ids the queue does not hold"
        );
    }

    Ok(json!(applied > 0))
}

// HistoryDelete archives the rows: each is hidden from the client's default
// history listing but kept, so duplicate checks and Weaver's own history
// still see the release, and the files Weaver manages for it are removed by
// the archive worker. One write hides every row of the request, and one
// archive operation takes them all. HistoryFinalDelete erases a row.
//
// Nothing here waits on the pipeline: both writes are the database's, and the
// worker removes the files on its own turn.
async fn archive_history(
    ctx: &NzbgetFacadeContext,
    request: &EditQueueRequest,
) -> Result<Value, RpcError> {
    let ids: Vec<u64> = request.ids.iter().map(|id| id.0).collect();
    let db = ctx.db.clone();
    // Only an entry whose archive was taken leaves the client's history; a
    // busy one stays listed for the client's next remove.
    let hidden = tokio::task::spawn_blocking(move || db.archive_nzbget_history(&ids))
        .await
        .map_err(|error| {
            RpcError::invalid_parameter(format!("{} failed: {error}", request.command))
        })?
        .map_err(|error| {
            RpcError::invalid_parameter(format!("{} failed: {error}", request.command))
        })?;
    if hidden < request.ids.len() as u64 {
        tracing::debug!(
            command = %request.command,
            applied = hidden,
            "editqueue named ids with no history row, or that are busy"
        );
    }
    Ok(json!(hidden > 0))
}

async fn group_final_delete(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
) -> Result<(), SchedulerError> {
    ctx.handle.cancel_job_and_delete_history(job_id).await
}

// GroupMoveTop / GroupMoveBottom / GroupMoveOffset. The move delta arrives in
// the legacy Offset argument (nzb360) or as the v13+ Param string.
async fn reorder_groups(
    ctx: &NzbgetFacadeContext,
    request: &EditQueueRequest,
    command: &str,
    to: GroupMove,
) -> Result<Value, RpcError> {
    let target = match to {
        GroupMove::Top => weaver_server_core::QueueMoveTarget::Top,
        GroupMove::Bottom => weaver_server_core::QueueMoveTarget::Bottom,
        GroupMove::Offset => {
            let offset = if request.offset != 0 {
                request.offset
            } else {
                request.param.trim().parse::<i64>().unwrap_or(0)
            };
            weaver_server_core::QueueMoveTarget::Offset(offset)
        }
    };
    // Preserve the moved set's relative order: for MoveTop the first listed id
    // must end topmost, so moves apply in reverse.
    let ids: Vec<JobId> = if matches!(target, weaver_server_core::QueueMoveTarget::Top) {
        request.ids.iter().rev().copied().collect()
    } else {
        request.ids.clone()
    };
    // One batched round-trip: `reorder_jobs` applies every move and then
    // persists+publishes once, instead of one scheduler round-trip (and one
    // persist+publish) per id.
    let moves = ids.into_iter().map(|job_id| (job_id, target)).collect();
    match ctx.handle.reorder_jobs(moves).await {
        Ok(()) => Ok(json!(true)),
        Err(SchedulerError::JobNotFound(_)) => Ok(json!(false)),
        Err(error) => Err(RpcError::invalid_parameter(format!(
            "{command} failed: {error}"
        ))),
    }
}

async fn set_job_category(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    requested: &str,
) -> Result<(), SchedulerError> {
    let category =
        weaver_server_core::ingest::resolve_submission_category(&ctx.config, Some(requested))
            .await
            .map_err(|error| SchedulerError::InvalidInput(InputFault::Category(error.into())))?;
    let mut metadata = Vec::new();
    let submitted = category.as_ref().map(|_| requested);
    record_submitted_category(&mut metadata, submitted, category.as_deref());
    let update = JobUpdate {
        category: category.map_or(FieldUpdate::Clear, FieldUpdate::Set),
        metadata_edits: [SUBMITTED_CATEGORY_KEY, SUBMITTED_CATEGORY_FOR_KEY]
            .into_iter()
            .map(|key| {
                let value = metadata
                    .iter()
                    .find(|(existing, _)| existing == key)
                    .map(|(_, value)| value.clone());
                (key.to_string(), value)
            })
            .collect(),
        ..JobUpdate::default()
    };
    ctx.handle.update_job(job_id, update).await
}

async fn set_job_password(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    password: &str,
) -> Result<(), SchedulerError> {
    let update = JobUpdate {
        password: if password.is_empty() {
            FieldUpdate::Clear
        } else {
            FieldUpdate::Set(password.to_string())
        },
        ..JobUpdate::default()
    };
    ctx.handle.update_job(job_id, update).await
}

async fn set_job_priority(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    param: &str,
) -> Result<(), SchedulerError> {
    // Weaver dispatches by a three-level label; the number the client set is
    // kept beside it and reported back. Force dispatches as HIGH.
    let priority = parse_nzbget_priority(param);
    let update = JobUpdate {
        metadata_edits: vec![
            (
                PRIORITY_ATTRIBUTE_KEY.to_string(),
                Some(priority_label(priority).as_str().to_string()),
            ),
            (
                SUBMITTED_PRIORITY_KEY.to_string(),
                Some(priority.to_string()),
            ),
        ],
        ..JobUpdate::default()
    };
    ctx.handle.update_job(job_id, update).await
}

async fn set_job_parameter(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    name: &str,
    value: &str,
) -> Result<(), SchedulerError> {
    let name = name.trim();
    if name.is_empty() {
        return Ok(());
    }
    let key = parameter_metadata_key(name)?;
    let value = parameter_metadata_value(name, value);
    let update = if value.is_empty() { None } else { Some(value) };
    upsert_job_metadata(ctx, job_id, key, update).await
}

// NZBGet exposes the drone id as a plain post-processing parameter, but
// weaver stores it under the canonical client-request-id metadata key.
fn parameter_metadata_key(name: &str) -> Result<&str, SchedulerError> {
    if name.eq_ignore_ascii_case("drone") {
        Ok(CLIENT_REQUEST_ID_ATTRIBUTE_KEY)
    } else if weaver_server_core::is_public_history_attribute_key(name) {
        Ok(name)
    } else {
        Err(SchedulerError::InvalidInput(InputFault::ReservedParameter))
    }
}

fn parameter_metadata_value(name: &str, value: &str) -> String {
    if name.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY) {
        QueuePriority::parse(value)
            .map_or_else(|_| value.to_string(), |level| level.as_str().to_string())
    } else {
        value.to_string()
    }
}

// Replace (or remove, when `value` is None) one metadata entry on a job,
// preserving the rest. Mirrors the GraphQL update_jobs upsert semantics.
async fn upsert_job_metadata(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    key: &str,
    value: Option<String>,
) -> Result<(), SchedulerError> {
    let update = JobUpdate {
        metadata_edits: vec![(key.to_string(), value)],
        ..JobUpdate::default()
    };
    ctx.handle.update_job(job_id, update).await
}

async fn mark_history(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    mark: NzbgetMarkStatus,
) -> Result<(), SchedulerError> {
    if !history_row_exists(ctx, job_id).await? {
        return Err(SchedulerError::JobNotFound(job_id));
    }
    let db = ctx.db.clone();
    // A missing duplicate candidate is not an error: NZBGet lets any history
    // item be marked, and for ordinary items only the mark is recorded.
    tokio::task::spawn_blocking(move || {
        weaver_server_core::post_processing::hooks::mark_history(&db, job_id, mark)
    })
    .await
    .map_err(|error| SchedulerError::Internal(InternalFault::TaskEnded(error)))?
    .map_err(SchedulerError::from)?;
    Ok(())
}

async fn history_row(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
) -> Result<Option<weaver_server_core::JobHistoryRow>, SchedulerError> {
    let db = ctx.db.clone();
    tokio::task::spawn_blocking(move || db.get_job_history(job_id.0))
        .await
        .map_err(|error| SchedulerError::Internal(InternalFault::TaskEnded(error)))?
        .map_err(SchedulerError::from)
}

async fn history_row_exists(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
) -> Result<bool, SchedulerError> {
    Ok(history_row(ctx, job_id).await?.is_some())
}

async fn update_history(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    update: JobUpdate,
) -> Result<(), SchedulerError> {
    let result = ctx.handle.update_history(job_id, update).await;
    // The parsed row is memoized by completion time, which an edit leaves
    // alone; forgetting it after the write also stops a poll that read the
    // row before the write from storing it again.
    ctx.history_cache.lock().await.forget(job_id.0);
    result
}

async fn set_history_category(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    requested: &str,
) -> Result<(), SchedulerError> {
    let category =
        weaver_server_core::ingest::resolve_submission_category(&ctx.config, Some(requested))
            .await
            .map_err(|error| SchedulerError::InvalidInput(InputFault::Category(error.into())))?;
    let mut metadata = Vec::new();
    let submitted = category.as_ref().map(|_| requested);
    record_submitted_category(&mut metadata, submitted, category.as_deref());
    let update = JobUpdate {
        category: category.map_or(FieldUpdate::Clear, FieldUpdate::Set),
        metadata_edits: [SUBMITTED_CATEGORY_KEY, SUBMITTED_CATEGORY_FOR_KEY]
            .into_iter()
            .map(|key| {
                let value = metadata
                    .iter()
                    .find(|(existing, _)| existing == key)
                    .map(|(_, value)| value.clone());
                (key.to_string(), value)
            })
            .collect(),
        ..JobUpdate::default()
    };
    update_history(ctx, job_id, update).await
}

async fn set_history_parameter(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
    name: &str,
    value: &str,
) -> Result<(), SchedulerError> {
    if !history_row_exists(ctx, job_id).await? {
        return Err(SchedulerError::JobNotFound(job_id));
    }
    let name = name.trim();
    if name.is_empty() {
        return Ok(());
    }
    let key = parameter_metadata_key(name)?;
    let value = parameter_metadata_value(name, value);
    let update = JobUpdate {
        metadata_edits: vec![(key.to_string(), (!value.is_empty()).then_some(value))],
        ..JobUpdate::default()
    };
    update_history(ctx, job_id, update).await
}

// GroupDupeDelete: the job is removed and its history row says it was
// removed as a duplicate.
async fn delete_as_duplicate(
    ctx: &NzbgetFacadeContext,
    job_id: JobId,
) -> Result<(), SchedulerError> {
    ctx.handle.cancel_duplicate_job(job_id).await?;
    ctx.history_cache.lock().await.forget(job_id.0);
    Ok(())
}

// The live queue in listing order, with each job's reported category and
// priority.
fn queue_order(ctx: &NzbgetFacadeContext) -> Vec<(QueueItem, String, i64)> {
    let jobs = ctx.queue.read_queue(|inner| {
        inner
            .jobs
            .iter()
            .map(|row| row.view(&inner.globals).list_info())
            .collect::<Vec<_>>()
    });
    jobs.iter()
        .map(|job| {
            (
                queue_item_from_job(job),
                reported_category(job.category.as_deref(), &job.metadata),
                nzbget_priority(&job.metadata),
            )
        })
        .filter(|(item, _, _)| {
            !matches!(
                item.state,
                QueueItemState::Completed | QueueItemState::Failed
            )
        })
        .collect()
}

// The offset moves that turn `current` into `target`, applied in order the
// way the scheduler applies a batch of moves.
fn moves_to_reach(
    current: &[JobId],
    target: &[JobId],
) -> Vec<(JobId, weaver_server_core::QueueMoveTarget)> {
    let mut order = current.to_vec();
    let mut moves = Vec::new();
    for (index, job_id) in target.iter().enumerate() {
        let Some(position) = order.iter().position(|id| id == job_id) else {
            continue;
        };
        if position == index {
            continue;
        }
        let id = order.remove(position);
        order.insert(index, id);
        moves.push((
            *job_id,
            weaver_server_core::QueueMoveTarget::Offset(index as i64 - position as i64),
        ));
    }
    moves
}

async fn apply_queue_order(
    ctx: &NzbgetFacadeContext,
    current: &[JobId],
    target: &[JobId],
    command: &str,
) -> Result<Value, RpcError> {
    let moves = moves_to_reach(current, target);
    if moves.is_empty() {
        return Ok(json!(true));
    }
    match ctx.handle.reorder_jobs(moves).await {
        Ok(()) => Ok(json!(true)),
        Err(SchedulerError::JobNotFound(_)) => Ok(json!(false)),
        Err(error) => Err(RpcError::invalid_parameter(format!(
            "{command} failed: {error}"
        ))),
    }
}

// GroupMoveBefore / GroupMoveAfter: the listed jobs, in the order given, land
// next to the job named by Param.
async fn move_groups_next_to(
    ctx: &NzbgetFacadeContext,
    request: &EditQueueRequest,
    after: bool,
) -> Result<Value, RpcError> {
    let Ok(anchor) = request.param.trim().parse::<u64>().map(JobId) else {
        return Ok(json!(false));
    };
    let current = queue_order(ctx)
        .into_iter()
        .map(|(item, _, _)| JobId(item.id))
        .collect::<Vec<_>>();
    let mut moved = Vec::new();
    for job_id in &request.ids {
        if *job_id == anchor || moved.contains(job_id) {
            continue;
        }
        if !current.contains(job_id) {
            return Ok(json!(false));
        }
        moved.push(*job_id);
    }
    let mut target = current
        .iter()
        .copied()
        .filter(|id| !moved.contains(id))
        .collect::<Vec<_>>();
    let Some(anchor_index) = target.iter().position(|id| *id == anchor) else {
        return Ok(json!(false));
    };
    let insert_at = if after {
        anchor_index + 1
    } else {
        anchor_index
    };
    target.splice(insert_at..insert_at, moved);
    apply_queue_order(ctx, &current, &target, &request.command).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SortDirection {
    Ascending,
    Descending,
    // No suffix: ascending, unless the jobs already are, then descending.
    Toggle,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SortKey {
    Name,
    Size,
    Left,
    Priority,
    Category,
    Age,
}

impl SortKey {
    fn parse(word: &str) -> Option<Self> {
        Some(match word {
            "name" => Self::Name,
            "size" => Self::Size,
            "left" => Self::Left,
            "priority" => Self::Priority,
            "category" => Self::Category,
            "age" => Self::Age,
            _ => return None,
        })
    }
}

// GroupSort: Param names the key (name, size, left, priority, category, age)
// with an optional + (ascending) or - (descending). The listed jobs, or the
// whole queue when none are listed, are sorted within the places they hold.
// Ascending is A to Z for name and category, smallest first for size and
// left, highest first for priority, and newest first for age.
async fn sort_groups(
    ctx: &NzbgetFacadeContext,
    request: &EditQueueRequest,
) -> Result<Value, RpcError> {
    let param = request.param.trim().to_ascii_lowercase();
    let (key, direction) = if let Some(key) = param.strip_suffix('+') {
        (key, SortDirection::Ascending)
    } else if let Some(key) = param.strip_suffix('-') {
        (key, SortDirection::Descending)
    } else {
        (param.as_str(), SortDirection::Toggle)
    };
    let Some(key) = SortKey::parse(key) else {
        return Ok(json!(false));
    };
    let queue = queue_order(ctx);
    let current = queue
        .iter()
        .map(|(item, _, _)| JobId(item.id))
        .collect::<Vec<_>>();
    let selected = |id: u64| request.ids.is_empty() || request.ids.contains(&JobId(id));
    let mut picked = queue
        .iter()
        .filter(|(item, _, _)| selected(item.id))
        .collect::<Vec<_>>();
    if picked.len() != request.ids.len() && !request.ids.is_empty() {
        return Ok(json!(false));
    }
    let compare = |left: &&(QueueItem, String, i64), right: &&(QueueItem, String, i64)| {
        let (left, left_category, left_priority) = left;
        let (right, right_category, right_priority) = right;
        match key {
            SortKey::Name => release_name(&left.original_title, &left.name)
                .to_lowercase()
                .cmp(&release_name(&right.original_title, &right.name).to_lowercase()),
            SortKey::Size => left.total_bytes.cmp(&right.total_bytes),
            SortKey::Left => left.remaining_bytes.cmp(&right.remaining_bytes),
            SortKey::Priority => right_priority.cmp(left_priority),
            SortKey::Category => left_category
                .to_lowercase()
                .cmp(&right_category.to_lowercase()),
            SortKey::Age => right.created_at.cmp(&left.created_at),
        }
    };
    let ascending_order = |picked: &mut Vec<&(QueueItem, String, i64)>| {
        picked.sort_by(|left, right| compare(left, right));
    };
    let already_ascending = picked
        .array_windows()
        .all(|[left, right]| compare(left, right) != std::cmp::Ordering::Greater);
    ascending_order(&mut picked);
    let descending = match direction {
        SortDirection::Ascending => false,
        SortDirection::Descending => true,
        SortDirection::Toggle => already_ascending,
    };
    if descending {
        picked.reverse();
    }
    let mut sorted = picked.into_iter().map(|(item, _, _)| JobId(item.id));
    let target = current
        .iter()
        .map(|id| {
            if selected(id.0) {
                sorted.next().unwrap_or(*id)
            } else {
                *id
            }
        })
        .collect::<Vec<_>>();
    apply_queue_order(ctx, &current, &target, &request.command).await
}

// Synthetic per-file IDs live above the NZBID range so they never collide
// with job ids in clients that mix both in one numeric space.
const LISTFILES_ID_STRIDE: u64 = 100_000;

// Build a synthetic listfiles file ID that always fits a positive `i32`.
//
// The raw `job_id * STRIDE + index` scheme overflows `i32::MAX` from job 21_475
// onward (job ids only ever grow), yet weaver emits it as XML-RPC `<i4>`, which
// strict clients parse as signed 32-bit and then choke on. We fold the value
// into the top quarter of the positive i32 range: still above any realistic
// NZBID, still distinct per file within a job, and always parseable. These IDs
// are display-only — weaver exposes no File* operations — so the cross-job
// aliasing the fold can introduce is harmless.
fn listfiles_file_id(job_id: JobId, index: usize) -> u64 {
    let raw = job_id
        .0
        .wrapping_mul(LISTFILES_ID_STRIDE)
        .wrapping_add(index as u64 + 1);
    0x4000_0000 | (raw & 0x3FFF_FFFF)
}

async fn listfiles(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    // v13+ signature is (IDFrom, IDTo, NZBID); older clients send (IDFrom,
    // IDTo) or a bare id. Use the last non-zero value as the job filter.
    let nzb_id = params
        .iter()
        .rev()
        .filter_map(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()))
        .find(|id| *id > 0)
        .map(|id| JobId(id as u64));

    // Require a job filter. A bare listfiles() (nzb_id = None) would load,
    // zstd-decompress, and XML-parse EVERY queued NZB serially on each poll —
    // unbounded CPU at read scope — and weaver exposes no File* operations that
    // consume an all-jobs file listing, so return an empty listing instead.
    let Some(job_id) = nzb_id else {
        return Ok(Value::Array(Vec::new()));
    };
    let targets: Vec<_> = ctx
        .queue
        .read_queue(|inner| inner.row(job_id).map(|row| row.info(&inner.globals)))
        .or_else(|| ctx.queue.history_rows().get(job_id).cloned())
        .into_iter()
        .collect();
    if targets.is_empty() {
        return Err(RpcError::invalid_parameter("nzb id not found in queue"));
    }

    let mut files = Vec::new();
    for info in targets {
        let job_id = info.job_id;
        let db = ctx.db.clone();
        let persisted =
            tokio::task::spawn_blocking(move || db.load_active_job_persisted_nzb(job_id))
                .await
                .map_err(|error| RpcError::invalid_parameter(format!("listfiles failed: {error}")))?
                .map_err(|error| {
                    RpcError::invalid_parameter(format!("listfiles failed: {error}"))
                })?;
        let Some((_, Some(nzb_zstd))) = persisted else {
            continue;
        };
        let Ok(nzb_bytes) = weaver_server_core::ingest::decode_persisted_nzb_bytes(&nzb_zstd)
        else {
            continue;
        };
        let Ok(nzb) = weaver_nzb::parse_nzb(&nzb_bytes) else {
            continue;
        };

        let item = queue_item_from_job(&info);
        let job_done = matches!(item.state, QueueItemState::Completed);
        let paused = item.state == QueueItemState::Paused;
        let output_dir = item.output_dir.clone().unwrap_or_default();
        for (index, file) in nzb.files.iter().enumerate() {
            let total: u64 = file
                .segments
                .iter()
                .map(|segment| segment.bytes as u64)
                .sum();
            // The job's snapshot says what of each file is still to come; a
            // file it says nothing of has all of it to come.
            let remaining = if job_done {
                0
            } else {
                info.file_remaining_bytes
                    .get(index)
                    .copied()
                    .unwrap_or(total)
                    .min(total)
            };
            // Recovery held back until a loss asks for it lists as NZBGet
            // lists its paused par files: paused, still to come.
            let held_back = !job_done
                && info
                    .file_parked_bytes
                    .get(index)
                    .is_some_and(|parked| *parked > 0);
            let (file_lo, file_hi) = size_parts(total);
            let (remaining_lo, remaining_hi) = size_parts(remaining);
            let filename = file
                .filename()
                .map(str::to_string)
                .unwrap_or_else(|| file.subject.clone());
            files.push(json!({
                "ID": listfiles_file_id(job_id, index),
                "NZBID": job_id.0,
                "NZBFilename": item.name,
                "NZBName": item.name,
                "NZBNicename": item.display_title,
                "Subject": file.subject,
                "Filename": filename,
                "DestDir": output_dir,
                "FileSizeLo": file_lo,
                "FileSizeHi": file_hi,
                "RemainingSizeLo": remaining_lo,
                "RemainingSizeHi": remaining_hi,
                "PostTime": file.date,
                "FilenameConfirmed": true,
                "Paused": paused || held_back,
                "ActiveDownloads": 0,
                "Progress": (total.saturating_sub(remaining))
                    .saturating_mul(1000)
                    .checked_div(total)
                    .unwrap_or(1000),
                "Priority": nzbget_priority(&info.metadata),
                "Category": reported_category(info.category.as_deref(), &info.metadata),
            }));
        }
    }
    Ok(Value::Array(files))
}

async fn postqueue(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    // Only the queue's rows can be post-processing; history rows are done.
    let jobs = ctx.queue.read_queue(|inner| {
        inner
            .jobs
            .iter()
            .filter_map(|row| {
                let view = row.view(&inner.globals);
                (matches!(view.status(), JobStatus::QueuedPostProcessing)
                    || queue_item_state_in_post_processing(queue_item_state(
                        QueueStateFacts::of_view(&view),
                    )))
                .then(|| view.list_info())
            })
            .collect::<Vec<_>>()
    });
    let items = jobs.iter().map(queue_item_from_job).collect::<Vec<_>>();
    let post_started = post_started_at(ctx, items.iter().map(|item| item.id).collect()).await;
    let entries = items
        .into_iter()
        .map(|item| {
            let info = post_progress_info(&item, post_started.get(&item.id).copied());
            let stage = PostStage::of(item.state);
            json!({
                "ID": item.id,
                "NZBID": item.id,
                "NZBName": item.name,
                "NZBNicename": item.display_title,
                "InfoName": item.name,
                "Stage": stage.as_str(),
                "ProgressLabel": info.text,
                "FileProgress": (item.progress_percent.clamp(0.0, 100.0) * 10.0) as u64,
                "StageProgress": info.stage_progress,
                "TotalTimeSec": info.total_time_sec,
                "StageTimeSec": info.stage_time_sec,
                "ScriptName": "",
                "ScriptStatus": stage.script_status(),
                "ScriptProgress": Value::Null,
                "Log": [],
            })
        })
        .collect::<Vec<_>>();
    Ok(Value::Array(entries))
}

// NZBGet feed listing backed by weaver's RSS seen-item store. Items weaver's
// filter rules grabbed report FETCHED; everything else the poller has
// already evaluated is BACKLOG. An item's URL can carry the site's key, so a
// caller that is not an Admin reads it redacted.
async fn viewfeed(
    ctx: &NzbgetFacadeContext,
    scope: CallerScope,
    params: Option<Value>,
    preview: bool,
) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    let feed_number = params
        .iter()
        .find_map(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()))
        .filter(|id| *id > 0)
        .ok_or_else(|| RpcError::invalid_parameter("viewfeed requires a feed id"))?;

    // config advertises feeds as sequential Feed1..N (sorted by id); resolve that
    // 1-based number back to the real db feed id so the two surfaces agree.
    let db = ctx.db.clone();
    let mut feeds = tokio::task::spawn_blocking(move || db.list_rss_feeds())
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("viewfeed failed: {error}")))?
        .unwrap_or_default();
    feeds.sort_by_key(|feed| feed.id);
    let feed_id = one_based_index(feed_number)
        .and_then(|index| feeds.get(index))
        .map(|feed| feed.id)
        .ok_or_else(|| RpcError::invalid_parameter("nzb feed not found"))?;

    let db = ctx.db.clone();
    let items = if preview {
        ctx.rss
            .preview_feed(feed_id)
            .await
            .map_err(|error| RpcError::invalid_parameter(format!("previewfeed failed: {error}")))?
    } else {
        tokio::task::spawn_blocking(move || db.list_rss_seen_items(Some(feed_id), Some(500)))
            .await
            .map_err(|error| RpcError::invalid_parameter(format!("viewfeed failed: {error}")))?
            .map_err(|error| RpcError::invalid_parameter(format!("viewfeed failed: {error}")))?
    };

    let entries = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let size = item.size_bytes.unwrap_or(0);
            let (size_lo, size_hi) = size_parts(size);
            let fetched = item.decision == RssSeenDecision::Submitted && item.job_id.is_some();
            let match_status = match item.decision {
                RssSeenDecision::Submitted | RssSeenDecision::Accepted => "ACCEPTED",
                RssSeenDecision::Rejected => "REJECTED",
                RssSeenDecision::Ignored
                | RssSeenDecision::Error
                | RssSeenDecision::Waiting
                | RssSeenDecision::Other(_) => "IGNORED",
            };
            let url = match item.item_url.as_deref() {
                Some(url) if scope.is_admin() => url.to_owned(),
                Some(url) => super::torrent_facade::redacted_article_link(url),
                None => String::new(),
            };
            json!({
                "ID": index as u64 + 1,
                "Title": item.item_title,
                "Filename": item.item_title,
                "URL": url,
                "SizeLo": size_lo,
                "SizeHi": size_hi,
                "SizeMB": bytes_to_mib(size),
                "Category": "",
                "AddCategory": "",
                "PauseNzb": false,
                "Priority": 0,
                "Time": item.published_at.unwrap_or(item.seen_at),
                "Match": match_status,
                "MatchStatus": match_status,
                "MatchRule": 0,
                "DupeKey": "",
                "DupeScore": 0,
                "DupeMode": DUPE_MODE_SCORE,
                "Status": if fetched { "FETCHED" } else { "BACKLOG" },
            })
        })
        .collect::<Vec<_>>();
    Ok(Value::Array(entries))
}

// Kick a refresh of every enabled RSS feed. NZBGet's fetchfeeds returns
// immediately; the sync itself runs in the background. Coalesced: a poll
// storm of fetchfeeds calls collapses into a single in-flight sync instead
// of spawning a new one (and a new local `tokio::spawn`) per call.
fn fetch_feeds(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    ctx.rss
        .request_background_sync()
        .map_err(|error| RpcError::invalid_parameter(format!("fetchfeeds failed: {error}")))?;
    Ok(json!(true))
}

// Per-server volume statistics backed by weaver's download-quota usage
// tracking. TotalSize is lifetime bytes per server; CustomSize is the
// current quota window (CustomTime = window start), matching how NZBGet
// clients use the custom counter. Rolling per-second/minute/hour histograms
// are not tracked and are reported as zeroed series.
async fn servervolumes(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    let db = ctx.db.clone();
    let usage = tokio::task::spawn_blocking(move || db.list_server_download_usage())
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("servervolumes failed: {error}")))?
        .map_err(|error| RpcError::invalid_parameter(format!("servervolumes failed: {error}")))?;

    let window_bytes = |entry: &weaver_server_core::servers::ServerDownloadUsage| {
        entry
            .lifetime_bytes
            .saturating_sub(entry.quota_baseline_bytes)
    };
    let total_lifetime: u64 = usage.iter().map(|entry| entry.lifetime_bytes).sum();
    let total_window: u64 = usage.iter().map(window_bytes).sum();

    // Entry 0 is NZBGet's all-servers aggregate.
    let mut entries = Vec::with_capacity(usage.len() + 1);
    entries.push(server_volume_entry(
        0,
        total_lifetime,
        total_window,
        0,
        unix_now_secs() as i64,
    ));
    for entry in &usage {
        entries.push(server_volume_entry(
            entry.server_id,
            entry.lifetime_bytes,
            window_bytes(entry),
            entry
                .window_start
                .map(|start| start.as_second())
                .unwrap_or(0),
            entry.updated_at.as_second(),
        ));
    }
    Ok(Value::Array(entries))
}

fn server_volume_entry(
    server_id: u32,
    total_bytes: u64,
    custom_bytes: u64,
    custom_time: i64,
    data_time: i64,
) -> Value {
    let (total_lo, total_hi) = size_parts(total_bytes);
    let (custom_lo, custom_hi) = size_parts(custom_bytes);
    json!({
        "ServerID": server_id,
        "DataTime": data_time,
        "FirstDay": 0,
        "TotalSizeLo": total_lo,
        "TotalSizeHi": total_hi,
        "TotalSizeMB": bytes_to_mib(total_bytes),
        "CustomSizeLo": custom_lo,
        "CustomSizeHi": custom_hi,
        "CustomSizeMB": bytes_to_mib(custom_bytes),
        "CustomTime": custom_time,
        // Weaver tracks no rolling download-rate series, so these are always
        // zero — but NZBGet's wire contract is FIXED-length windows (60 secs,
        // 60 mins, 24 hours), and a strict client may index a fixed offset
        // (e.g. BytesPerSeconds[59]) or chart a fixed-length series. Emit the
        // zero-filled fixed lengths; servervolumes is a cold endpoint, so the
        // 144-element alloc per server is immaterial.
        "BytesPerSeconds": vec![0u32; 60],
        "BytesPerMinutes": vec![0u32; 60],
        "BytesPerHours": vec![0u32; 24],
        "BytesPerDays": [],
        "SecSlot": 0,
        "MinSlot": 0,
        "HourSlot": 0,
        "DaySlot": 0,
    })
}

// NZBGet's message kind for an event. One of a kind this version does not have
// is told as information.
fn log_entry_kind(kind: &StoredEventKind) -> &'static str {
    let Some(kind) = kind.known() else {
        return "INFO";
    };
    match kind {
        EventKind::JobFailed
        | EventKind::RepairFailed
        | EventKind::ExtractionMemberFailed
        | EventKind::ExtractionFailed
        | EventKind::SegmentFailedPermanent
        | EventKind::ScriptError => "ERROR",
        EventKind::ScriptWarning => "WARNING",
        EventKind::ScriptDetail => "DETAIL",
        EventKind::ScriptDebug => "DEBUG",
        EventKind::JobCreated
        | EventKind::JobPaused
        | EventKind::JobResumed
        | EventKind::JobCancelled
        | EventKind::JobCompleted
        | EventKind::DownloadStarted
        | EventKind::DownloadFinished
        | EventKind::DownloadPipelineDrained
        | EventKind::ServerAttempt
        | EventKind::ArticleDownloaded
        | EventKind::ArticleNotFound
        | EventKind::SegmentDecoded
        | EventKind::SegmentCommitted
        | EventKind::FileComplete
        | EventKind::FileMissing
        | EventKind::VerificationStarted
        | EventKind::VerificationComplete
        | EventKind::JobVerificationStarted
        | EventKind::JobVerificationComplete
        | EventKind::RepairStarted
        | EventKind::RepairComplete
        | EventKind::ExtractionReady
        | EventKind::ExtractionMemberStarted
        | EventKind::ExtractionMemberWaitingStarted
        | EventKind::ExtractionMemberWaitingFinished
        | EventKind::ExtractionMemberAppendStarted
        | EventKind::ExtractionMemberAppendFinished
        | EventKind::ExtractionMemberFinished
        | EventKind::ExtractionProgress
        | EventKind::ExtractionComplete
        | EventKind::ArchiveDemoted
        | EventKind::RecoverySetUnused
        | EventKind::SfvMismatch
        | EventKind::StagedDeliveryLeft
        | EventKind::MoveToCompleteStarted
        | EventKind::MoveToCompleteFinished
        | EventKind::MoveToCompleteFailed
        | EventKind::SegmentRetryScheduled
        | EventKind::GlobalPaused
        | EventKind::GlobalResumed
        | EventKind::PhaseProgressUpdated
        | EventKind::PostProcessingScript
        | EventKind::ScriptOutput => "INFO",
    }
}

fn job_events_to_log_entries(
    events: Vec<weaver_server_core::history::timeline::JobEventRecord>,
    id_from: u64,
    limit: usize,
    label: impl Fn(&weaver_server_core::history::timeline::JobEvent) -> String,
) -> Vec<Value> {
    let mut entries = events
        .into_iter()
        .map(|event| {
            // Job events carry epoch milliseconds; NZBGet log times are
            // epoch seconds.
            let timestamp = event.timestamp.max(0) as u64 / 1000;
            json!({
                "ID": event.id,
                "Kind": log_entry_kind(&event.kind),
                "Time": timestamp,
                "Text": label(&event.event),
            })
        })
        .filter(|entry| id_from == 0 || entry["ID"].as_u64().unwrap_or(0) >= id_from)
        .collect::<Vec<_>>();
    entries.sort_by_key(|entry| entry["ID"].as_u64().unwrap_or(0));
    if limit > 0 && entries.len() > limit {
        let excess = entries.len() - limit;
        entries.drain(..excess);
    }
    entries
}

// The most entries one `log` call returns.
const LOG_ENTRIES_MAX_LIMIT: usize = 1000;

// Global message log assembled from the event tails of current queue jobs.
async fn log_entries(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    let id_from = optional_i64_param(&params, 0)?.unwrap_or(0).max(0) as u64;
    let limit =
        count_param(optional_i64_param(&params, 1)?.unwrap_or(0)).min(LOG_ENTRIES_MAX_LIMIT);

    let history = ctx.queue.history_rows();
    let ids: Vec<u64> = ctx.queue.read_queue(|inner| {
        inner
            .jobs
            .iter()
            .map(|row| row.id.0)
            .chain(history.iter().map(|job| job.job_id.0))
            .collect()
    });
    let db = ctx.db.clone();
    // `limit == 0` means "no cap" everywhere else in this RPC surface, but an
    // unbounded fetch across every queued job in one query is not a
    // reasonable default, so fall back to a sane cap.
    let query_limit = if limit == 0 { 100 } else { limit };
    let events = tokio::task::spawn_blocking(move || {
        db.get_recent_job_events_multi(&ids, id_from, query_limit)
    })
    .await
    .map_err(|error| RpcError::invalid_parameter(format!("log unavailable: {error}")))?
    .map_err(|error| RpcError::invalid_parameter(format!("log unavailable: {error}")))?;
    // Names only for the jobs the returned events name.
    let wanted = events
        .iter()
        .map(|event| event.job_id)
        .collect::<HashSet<_>>();
    let mut names: HashMap<u64, String> = ctx.queue.read_queue(|inner| {
        wanted
            .iter()
            .filter_map(|id| {
                let row = inner.row(JobId(*id))?;
                Some((*id, row.view(&inner.globals).job().name.clone()))
            })
            .collect()
    });
    for job in history.iter() {
        if wanted.contains(&job.job_id.0) {
            names
                .entry(job.job_id.0)
                .or_insert_with(|| job.name.clone());
        }
    }

    Ok(Value::Array(job_events_to_log_entries(
        events,
        id_from,
        limit,
        |event| match names.get(&event.job_id) {
            Some(name) => format!("[{name}] {}", event.message),
            None => event.message.clone(),
        },
    )))
}

// Per-download log (NZBGet keeps one per NZB; weaver's job event timeline is
// the equivalent).
async fn loadlog(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    if params.is_empty() {
        return Err(RpcError::invalid_parameter("loadlog requires an nzb id"));
    }
    let job_id = parse_job_id_value(&params[0])?;
    let id_from = optional_i64_param(&params, 1)?.unwrap_or(0).max(0) as u64;
    let limit = count_param(optional_i64_param(&params, 2)?.unwrap_or(0));

    let db = ctx.db.clone();
    let events =
        tokio::task::spawn_blocking(move || db.get_job_event_records_latest(job_id.0, 1000))
            .await
            .map_err(|error| RpcError::invalid_parameter(format!("loadlog unavailable: {error}")))?
            .map_err(|error| {
                RpcError::invalid_parameter(format!("loadlog unavailable: {error}"))
            })?;

    Ok(Value::Array(job_events_to_log_entries(
        events,
        id_from,
        limit,
        |event| event.message.clone(),
    )))
}

fn writelog(params: Option<Value>) -> Result<Value, RpcError> {
    let params = positional_params(params.clone()).unwrap_or_default();
    let kind = params
        .first()
        .and_then(Value::as_str)
        .unwrap_or("INFO")
        .to_string();
    let text = params
        .get(1)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    match kind.to_ascii_uppercase().as_str() {
        "ERROR" => tracing::error!(target: "weaver::nzbget_facade", "{text}"),
        "WARNING" => tracing::warn!(target: "weaver::nzbget_facade", "{text}"),
        _ => tracing::info!(target: "weaver::nzbget_facade", "{text}"),
    }
    Ok(json!(true))
}

fn scheduler_rpc_error(command: &str, error: SchedulerError) -> RpcError {
    RpcError::invalid_parameter(format!("{command} failed: {error}"))
}

async fn pause_download(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    ctx.scheduled_resume
        .pause_all()
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("pausedownload failed: {error}")))?;
    Ok(json!(true))
}

async fn resume_download(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    ctx.scheduled_resume
        .resume_all()
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("resumedownload failed: {error}")))?;
    Ok(json!(true))
}

async fn pause_post_processing(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    ctx.handle
        .pause_post_processing()
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("pausepost failed: {error}")))?;
    Ok(json!(true))
}

async fn resume_post_processing(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    ctx.handle
        .resume_post_processing()
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("resumepost failed: {error}")))?;
    Ok(json!(true))
}

// Return the live NZBGet extension declarations, including every supported kind.
async fn loadextensions(ctx: &NzbgetFacadeContext) -> Result<Value, RpcError> {
    fn failed(error: impl std::fmt::Display) -> RpcError {
        RpcError::invalid_parameter(format!("loadextensions failed: {error}"))
    }
    let db = ctx.db.clone();
    let directory = tokio::task::spawn_blocking(move || db.post_processing_script_directory())
        .await
        .map_err(failed)?
        .map_err(failed)?;
    let storage = ctx.queue.storage_capacity();
    let at = Location::local(&directory);
    let listing = StorageCapacity::request_read(storage.as_deref(), at, move || {
        weaver_server_core::post_processing::listing::list_scripts(&directory)
    })
    .await
    .map_err(failed)?
    .map_err(failed)?;
    tracing::info!(
        count = listing.scripts.len(),
        problems = listing.problems.len(),
        "NZBGet facade listed the scripts directory"
    );
    use weaver_server_core::post_processing::model::ScriptKind;
    Ok(Value::Array(listing.scripts.into_iter().map(|script| {
        let manifest = &script.manifest;
        json!({
            "Name": script.name.as_str(),
            "DisplayName": manifest.display_name(),
            "Entry": manifest.entrypoint(),
            "Location": script.root.join(manifest.entrypoint()).to_string_lossy(),
            "RootDir": script.root.to_string_lossy(),
            "Version": manifest.version().unwrap_or_default(),
            "PostScript": manifest.kinds().contains(&ScriptKind::PostProcessing),
            "QueueScript": manifest.kinds().contains(&ScriptKind::Queue),
            "ScanScript": manifest.kinds().contains(&ScriptKind::Scan),
            "SchedulerScript": manifest.kinds().contains(&ScriptKind::Scheduler),
            "FeedScript": manifest.kinds().contains(&ScriptKind::Feed),
            "QueueEvents": manifest.queue_events().iter().map(|event| event.as_str()).collect::<Vec<_>>().join(","),
            "TaskTime": manifest.task_times().iter().map(ToString::to_string).collect::<Vec<_>>().join(";"),
        })
    }).collect()))
}

async fn set_scan_paused(ctx: &NzbgetFacadeContext, paused: bool) -> Result<Value, RpcError> {
    // Delegate to the live WatchFolderService so the flag actually reconciles the
    // running scanner (stops/starts the poll + realtime tasks). Writing the
    // setting and flipping the shared-config flag by hand — as this did before —
    // left the already-spawned poller looping on its start-time snapshot, so
    // pausescan reported ScanPaused=true while imports kept happening (and
    // resumescan could not restart a properly-paused task).
    ctx.watch_folder
        .set_scanning_paused(paused)
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("pausescan failed: {error}")))?;
    Ok(json!(true))
}

// Longest accepted `scheduleresume` delay. NZBGet clamps similarly; this
// keeps hostile inputs from arming year-long timers.
const MAX_SCHEDULE_RESUME_SECS: i64 = 60 * 60 * 24 * 30;

async fn scheduleresume(
    ctx: &NzbgetFacadeContext,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    let seconds = optional_i64_param(&params, 0)?.ok_or_else(|| {
        RpcError::invalid_parameter("scheduleresume requires seconds until resume")
    })?;
    if seconds <= 0 || seconds > MAX_SCHEDULE_RESUME_SECS {
        return Err(RpcError::invalid_parameter(
            "scheduleresume seconds must be between 1 and 2592000",
        ));
    }

    let resume_at = unix_now_secs() + seconds as u64;
    ctx.scheduled_resume
        .schedule_resume(resume_at)
        .await
        .map_err(|error| RpcError::invalid_parameter(format!("scheduleresume failed: {error}")))?;
    Ok(json!(true))
}

async fn rate(ctx: &NzbgetFacadeContext, params: Option<Value>) -> Result<Value, RpcError> {
    let params = positional_params(params)?;
    let kib_per_sec = optional_i64_param(&params, 0)?
        .ok_or_else(|| RpcError::invalid_parameter("rate requires a limit in KB/s"))?;
    let bytes_per_sec = u64::try_from(kib_per_sec.max(0))
        .unwrap_or(0)
        .saturating_mul(1024);

    // NZBGet's 0 is no limit. The limit is the global download row, so
    // `status` and the weaver UI agree with it.
    ctx.handle
        .save_download_limit(
            &ctx.db,
            &ctx.config,
            (bytes_per_sec != 0).then_some(bytes_per_sec),
        )
        .await
        .map_err(|error| scheduler_rpc_error("rate", error))?;
    Ok(json!(true))
}

fn positional_params(params: Option<Value>) -> Result<Vec<Value>, RpcError> {
    match params {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(values)) => Ok(values),
        Some(_) => Err(RpcError::invalid_parameter(
            "only positional parameter arrays are supported",
        )),
    }
}

fn required_string_param(params: &[Value], index: usize) -> Result<String, RpcError> {
    optional_string_param(params, index)?.ok_or_else(|| {
        RpcError::invalid_parameter(format!("parameter {index} must be a non-empty string"))
    })
}

fn optional_string_param(params: &[Value], index: usize) -> Result<Option<String>, RpcError> {
    let Some(value) = params.get(index) else {
        return Ok(None);
    };
    match value {
        Value::Null => Ok(None),
        Value::String(value) if value.trim().is_empty() => Ok(None),
        Value::String(value) => Ok(Some(value.clone())),
        _ => Err(RpcError::invalid_parameter(format!(
            "parameter {index} must be a string"
        ))),
    }
}

fn optional_bool_param(params: &[Value], index: usize) -> Result<Option<bool>, RpcError> {
    let Some(value) = params.get(index) else {
        return Ok(None);
    };
    match value {
        Value::Null => Ok(None),
        Value::Bool(value) => Ok(Some(*value)),
        Value::Number(value) => Ok(value.as_i64().map(|n| n != 0)),
        Value::String(value) if value.eq_ignore_ascii_case("true") => Ok(Some(true)),
        Value::String(value) if value.eq_ignore_ascii_case("false") => Ok(Some(false)),
        _ => Err(RpcError::invalid_parameter(format!(
            "parameter {index} must be a boolean"
        ))),
    }
}

// A count parameter: none below zero, and every one past the address space.
fn count_param(value: i64) -> usize {
    usize::try_from(value.max(0)).unwrap_or(usize::MAX)
}

// The index of the 1-based `number`, none where it names no addressable
// position.
fn one_based_index(number: i64) -> Option<usize> {
    usize::try_from(number.checked_sub(1)?).ok()
}

fn optional_i64_param(params: &[Value], index: usize) -> Result<Option<i64>, RpcError> {
    let Some(value) = params.get(index) else {
        return Ok(None);
    };
    match value {
        Value::Null => Ok(None),
        Value::Number(value) => value.as_i64().map(Some).ok_or_else(|| {
            RpcError::invalid_parameter(format!("parameter {index} must be an integer"))
        }),
        Value::String(value) if value.trim().is_empty() => Ok(None),
        Value::String(value) => value.parse::<i64>().map(Some).map_err(|_| {
            RpcError::invalid_parameter(format!("parameter {index} must be an integer"))
        }),
        _ => Err(RpcError::invalid_parameter(format!(
            "parameter {index} must be an integer"
        ))),
    }
}

fn parse_job_id_value(value: &Value) -> Result<JobId, RpcError> {
    match value {
        Value::Number(value) => value
            .as_u64()
            .map(JobId)
            .ok_or_else(|| RpcError::invalid_parameter("job id must be a positive integer")),
        Value::String(value) => value
            .parse::<u64>()
            .map(JobId)
            .map_err(|_| RpcError::invalid_parameter("job id must be a positive integer")),
        _ => Err(RpcError::invalid_parameter(
            "job id must be a positive integer",
        )),
    }
}

fn parse_parameter_pairs(value: Option<&Value>) -> Result<Vec<(String, String)>, RpcError> {
    let mut out = Vec::new();
    let Some(value) = value else {
        return Ok(out);
    };
    match value {
        Value::Null => Ok(out),
        Value::Array(values) => {
            if values
                .iter()
                .all(|value| matches!(value, Value::Object(object) if object.contains_key("Name")))
            {
                for value in values {
                    let object = value.as_object().expect("object checked above");
                    let Some(name) = object.get("Name").and_then(Value::as_str) else {
                        continue;
                    };
                    if let Some(value) = object.get("Value").and_then(value_to_string) {
                        insert_parameter(&mut out, name.to_string(), value);
                    }
                }
                return Ok(out);
            }
            let (pairs, []) = values.as_chunks::<2>() else {
                return Err(RpcError::invalid_parameter(
                    "parameter pairs must contain an even number of values",
                ));
            };
            for pair in pairs {
                let Some(name) = pair[0].as_str() else {
                    return Err(RpcError::invalid_parameter(
                        "parameter pair names must be strings",
                    ));
                };
                if let Some(value) = value_to_string(&pair[1]) {
                    insert_parameter(&mut out, name.to_string(), value);
                }
            }
            Ok(out)
        }
        Value::Object(object) => {
            for (key, value) in object {
                if let Some(value) = value_to_string(value) {
                    insert_parameter(&mut out, key.clone(), value);
                }
            }
            Ok(out)
        }
        _ => Err(RpcError::invalid_parameter(
            "parameters must be an array or object",
        )),
    }
}

fn insert_parameter(out: &mut Vec<(String, String)>, name: String, value: String) {
    if let Some(index) = out.iter().position(|(existing, _)| existing == &name) {
        out.remove(index);
    }
    out.push((name, value));
}

fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Array(_) | Value::Object(_) => Some(value.to_string()),
    }
}

fn response_parameters(client_request_id: Option<&str>, attributes: &[Attribute]) -> Vec<Value> {
    let mut params = Vec::new();
    if let Some(client_request_id) = client_request_id.filter(|value| !value.trim().is_empty()) {
        params.push(json!({ "Name": "drone", "Value": client_request_id }));
    }
    for attribute in attributes {
        if attribute.key == CLIENT_REQUEST_ID_ATTRIBUTE_KEY
            || attribute.key.eq_ignore_ascii_case("drone")
        {
            continue;
        }
        params.push(json!({ "Name": attribute.key, "Value": attribute.value }));
    }
    params
}

fn priority_label(priority: i64) -> QueuePriority {
    if priority > 0 {
        QueuePriority::High
    } else if priority < 0 {
        QueuePriority::Low
    } else {
        QueuePriority::Normal
    }
}

// The NZBGet priority a client set, kept beside weaver's three-level label.
const SUBMITTED_PRIORITY_KEY: &str = "weaver.nzbget.priority";
const FORCE_PRIORITY: i64 = 900;

fn record_submitted_priority(metadata: &mut Vec<(String, String)>, priority: i64) {
    metadata.retain(|(key, _)| key != SUBMITTED_PRIORITY_KEY);
    metadata.push((SUBMITTED_PRIORITY_KEY.to_string(), priority.to_string()));
}

// The priority the facade reports: the number the client set while it still
// agrees with the job's label, otherwise the label's own number. A label
// changed elsewhere wins.
fn nzbget_priority(metadata: &[(String, String)]) -> i64 {
    let label = metadata
        .iter()
        .rev()
        .find(|(key, _)| key.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY))
        .map_or(Some(QueuePriority::Normal), |(_, value)| {
            QueuePriority::parse(value).ok()
        });
    let submitted = metadata
        .iter()
        .rev()
        .find(|(key, _)| key == SUBMITTED_PRIORITY_KEY)
        .and_then(|(_, value)| value.parse::<i64>().ok());
    match submitted {
        Some(priority) if Some(priority_label(priority)) == label => priority,
        _ => match label {
            Some(QueuePriority::High) => 50,
            Some(QueuePriority::Low) => -50,
            Some(QueuePriority::Normal) | None => 0,
        },
    }
}

// A priority as a number or one of NZBGet's level names.
fn parse_nzbget_priority(param: &str) -> i64 {
    let trimmed = param.trim();
    if let Ok(numeric) = trimmed.parse::<i64>() {
        return numeric;
    }
    match trimmed
        .to_ascii_lowercase()
        .replace([' ', '_', '-'], "")
        .as_str()
    {
        "force" => FORCE_PRIORITY,
        "veryhigh" => 100,
        "high" => 50,
        "low" => -50,
        "verylow" => -100,
        _ => 0,
    }
}

fn active_downloads(item: &QueueItem) -> u32 {
    if nzbget_has_active_download(item.state) {
        1
    } else {
        0
    }
}

fn nzbget_has_active_download(state: QueueItemState) -> bool {
    matches!(
        state,
        QueueItemState::Downloading | QueueItemState::FetchingRepairData
    )
}

fn nzbget_queue_status(state: QueueItemState) -> &'static str {
    match state {
        QueueItemState::AwaitingQueueScripts => "EXECUTING_SCRIPT",
        QueueItemState::Queued => "QUEUED",
        QueueItemState::Downloading
        | QueueItemState::FetchingRepairData
        | QueueItemState::FinalizingDownload
        | QueueItemState::FetchingMetadata
        | QueueItemState::Stalled => "DOWNLOADING",
        QueueItemState::Checking | QueueItemState::Verifying | QueueItemState::CheckingFiles => {
            "VERIFYING_SOURCES"
        }
        QueueItemState::Repairing => "REPAIRING",
        QueueItemState::Extracting => "UNPACKING",
        QueueItemState::Finalizing => "MOVING",
        QueueItemState::PostProcessing => "EXECUTING_SCRIPT",
        QueueItemState::Paused => "PAUSED",
        QueueItemState::Completed | QueueItemState::Seeding => "SUCCESS",
        QueueItemState::Failed => "FAILURE",
    }
}

// Group status for listgroups. Downloads that finished transfer but wait for
// a repair/extraction slot report NZBGet's PP_QUEUED instead of QUEUED so
// clients render them as post-processing, not "not started".
// The runs NZBGet would list under ScriptStatuses: its post-processing
// scripts run in the job's post-processing stage and nowhere else. Event
// scripts and fire-and-forget runs have no counterpart there, and a FAILURE
// from one would make Sonarr and Radarr reject a good download.
fn nzbget_post_processing_scripts(
    scripts: &[weaver_server_core::post_processing::model::ScriptResult],
) -> impl Iterator<Item = &weaver_server_core::post_processing::model::ScriptResult> {
    use weaver_server_core::post_processing::model::ScriptEventLabel;
    scripts
        .iter()
        .filter(|script| script.event == ScriptEventLabel::PostProcessing && !script.background)
}

// NZBGet's per-script status: SUCCESS for exit 93, NONE for exit 95
// (skipped), FAILURE for everything else including a script that could not
// start. A warning is a failure there, so it is one here too.
fn nzbget_script_status(
    status: weaver_server_core::post_processing::model::ScriptStatus,
) -> StageStatus {
    use weaver_server_core::post_processing::model::ScriptStatus;
    match status {
        ScriptStatus::Succeeded => StageStatus::Success,
        ScriptStatus::Skipped => StageStatus::None,
        ScriptStatus::Warning
        | ScriptStatus::Failed
        | ScriptStatus::TimedOut
        | ScriptStatus::Cancelled
        | ScriptStatus::Interrupted => StageStatus::Failure,
    }
}

// The job-level ScriptStatus that Sonarr and Radarr act on, derived from the
// per-script statuses the way NZBGet derives it: any FAILURE makes the job a
// FAILURE, otherwise any SUCCESS makes it a SUCCESS, otherwise NONE.
fn nzbget_script_rollup(
    scripts: &[weaver_server_core::post_processing::model::ScriptResult],
) -> StageStatus {
    let mut rollup = StageStatus::None;
    for status in
        nzbget_post_processing_scripts(scripts).map(|script| nzbget_script_status(script.status))
    {
        match status {
            StageStatus::Failure => return StageStatus::Failure,
            StageStatus::Success => rollup = StageStatus::Success,
            StageStatus::None => {}
        }
    }
    rollup
}

fn nzbget_group_status(item: &QueueItem) -> &'static str {
    use weaver_server_api::QueuePostState;

    if item.state == QueueItemState::Queued
        && matches!(
            item.post_state,
            QueuePostState::QueuedRepair
                | QueuePostState::QueuedExtract
                | QueuePostState::AwaitingRepair
                | QueuePostState::WaitingForVolumes
        )
    {
        return "PP_QUEUED";
    }
    nzbget_queue_status(item.state)
}

fn size_parts(value: u64) -> (u32, u32) {
    ((value & 0xffff_ffff) as u32, (value >> 32) as u32)
}

fn bytes_to_mib(value: u64) -> u64 {
    value / 1_048_576
}

fn is_http_url(value: &str) -> bool {
    value.starts_with("http://") || value.starts_with("https://")
}

fn config_entry(name: &str, value: &str) -> Value {
    json!({ "Name": name, "Value": value })
}

fn category_dest_dir(complete_dir: &str, name: &str) -> String {
    Location::from_text(complete_dir).join(name).to_string()
}

#[cfg(test)]
mod count_param_tests {
    use super::*;

    #[test]
    fn a_category_folder_lies_in_the_complete_folder() {
        assert_eq!(
            category_dest_dir("/smb/nas/Media/done", "tv"),
            "/smb/nas/Media/done/tv"
        );
        assert_eq!(
            std::path::PathBuf::from(category_dest_dir("/srv/done", "tv")),
            std::path::Path::new("/srv/done").join("tv")
        );
    }

    // A count or a feed number past 4G does not wrap to a small one, on
    // every pointer width.
    #[test]
    fn counts_and_numbers_past_u32_do_not_wrap() {
        assert_eq!(count_param(-3), 0);
        assert_eq!(count_param(5), 5);
        assert_eq!(
            count_param((1 << 32) + 5).min(LOG_ENTRIES_MAX_LIMIT),
            LOG_ENTRIES_MAX_LIMIT
        );
        assert!(count_param((1 << 32) + 5) > 5);

        assert_eq!(one_based_index(1), Some(0));
        assert_eq!(one_based_index(3), Some(2));
        assert_eq!(one_based_index(0), None);
        assert_eq!(one_based_index(i64::MIN), None);
        let past = one_based_index((1 << 32) + 1);
        assert_ne!(past, Some(0));
        assert_eq!(past, usize::try_from(1_u64 << 32).ok());
    }
}

#[cfg(test)]
mod active_download_state_tests {
    use super::*;

    #[test]
    fn repair_fetch_counts_as_network_active_but_finalization_does_not() {
        assert!(nzbget_has_active_download(
            QueueItemState::FetchingRepairData
        ));
        assert!(!nzbget_has_active_download(
            QueueItemState::FinalizingDownload
        ));
    }
}

#[cfg(test)]
mod submitted_category_tests {
    use super::*;

    fn stored(submitted: &str) -> Option<String> {
        let mut metadata = Vec::new();
        record_submitted_category(&mut metadata, Some(submitted), Some("tv"));
        metadata
            .into_iter()
            .find(|(key, _)| key == SUBMITTED_CATEGORY_KEY)
            .map(|(_, value)| value)
    }

    #[test]
    fn short_labels_are_kept_as_submitted() {
        assert_eq!(stored(" TV-Sonarr ").as_deref(), Some("TV-Sonarr"));
        assert_eq!(stored("tv"), None);
        let exact = "a".repeat(MAX_SUBMITTED_CATEGORY_BYTES);
        assert_eq!(stored(&exact), Some(exact));
    }

    #[test]
    fn long_labels_are_cut_on_a_character_boundary() {
        let long = format!("tv-{}", "x".repeat(1 << 20));
        let kept = stored(&long).unwrap();
        assert_eq!(kept.len(), MAX_SUBMITTED_CATEGORY_BYTES);
        assert!(long.starts_with(&kept));

        // A two-byte character straddling the limit is left out whole.
        let straddling = format!("{}é", "a".repeat(MAX_SUBMITTED_CATEGORY_BYTES - 1));
        let kept = stored(&straddling).unwrap();
        assert_eq!(kept, "a".repeat(MAX_SUBMITTED_CATEGORY_BYTES - 1));
    }
}

#[cfg(test)]
mod health_and_stage_tests {
    use super::*;

    #[test]
    fn health_is_weighed_over_the_bytes_that_are_not_recovery() {
        assert_eq!(nzbget_health_of(1000, 100, 0), 1000);
        assert_eq!(nzbget_health_of(1000, 100, 90), 900);
        assert_eq!(nzbget_health_of(1_000_000, 0, 1), 999);
        assert_eq!(nzbget_health_of(100, 100, 5), 1000);
    }

    #[test]
    fn a_stage_with_no_byte_total_is_measured_to_now() {
        let entry = |total_bytes: f64| QueuePhaseProgress {
            phase: QueuePhase::Repairing,
            completed_bytes: 0.0,
            total_bytes,
            progress_percent: 0.0,
            rate_bps: None,
            estimated_remaining_ms: None,
            started_at_epoch_ms: 1_000.0,
            updated_at_epoch_ms: 1_000.0,
        };
        assert_eq!(stage_measured_to(&entry(0.0), 9_000.0), 9_000.0);
        assert_eq!(stage_measured_to(&entry(10.0), 9_000.0), 1_000.0);
    }
}

#[cfg(test)]
mod category_tests {
    use super::*;

    // A row marked as an automatic cross-seed's is told apart from its
    // category, as it was while it seeded; no other is.
    #[test]
    fn a_marked_row_is_reported_apart_from_its_category() {
        let mut metadata = Vec::new();
        assert_eq!(reported_category(Some("tv"), &metadata), "tv");
        weaver_server_core::history::attributes::record_set_apart(&mut metadata, true);
        assert_eq!(reported_category(Some("tv"), &metadata), "tv.cross-seed");
        assert_eq!(reported_category(None, &metadata), "cross-seed");
        for apart in ["cross-seed", "tv.cross-seed", "TV.Cross-Seed"] {
            assert_eq!(reported_category(Some(apart), &metadata), apart);
        }
        for ordinary in ["my-cross-seed", "cross-seeds", "é"] {
            let reported = reported_category(Some(ordinary), &metadata);
            assert_eq!(reported, format!("{ordinary}.cross-seed"));
        }
    }
}
