// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use axum::extract::{
    ConnectInfo, Extension, WebSocketUpgrade,
    ws::{CloseFrame, Message, WebSocket},
};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use graphql_turbo::http::{
    AcceptedWebSocket, Bytes, MessageTransport, MultipartOptions, OriginPolicy, RequestHead,
    RequestOptions, WebSocketConnection, WebSocketOptions, WsClosed, WsFrame, WsMessage,
};
use graphql_turbo::{
    BatchRequest, BatchResponse, Data, Executor, LimitMode, ParseRequestError, Response,
    ServerError, Value,
    futures_util::{
        StreamExt,
        future::BoxFuture,
        stream::{self, BoxStream},
    },
    runtime::Runtime,
};
use std::{
    future::{Future, ready},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc, watch};
use weaver_server_core::security::HttpAuthority;

use weaver_server_api::WeaverSchema;
use weaver_server_core::auth::CallerScope;

use crate::http::json_response::GraphqlResponse;
use weaver_server_api::refusal_code::RefusalCode;

const WEBSOCKET_AUTH_RECHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The most subscriptions one GraphQL socket may hold live at once. A
/// subscribe past it is refused for that operation alone, with an `error`
/// message for its id; the socket and its other subscriptions stay up. A
/// subscription frees its place when its stream ends, when the client stops
/// it, or when the socket closes.
const MAX_LIVE_SUBSCRIPTIONS_PER_SOCKET: usize = 32;

/// The most operations of any kind one GraphQL socket may hold at once.
const MAX_OPERATIONS_PER_SOCKET: usize = 10_000;

/// The most messages of a client that wait for the protocol. A socket past it
/// is closed with 4429.
const MAX_PENDING_MESSAGES: usize = 32;

/// The most GraphQL sockets one caller may hold open at once, counted per
/// credential: one API key, one login or browser session, or the one local
/// session every trusted-network browser shares when login is off. A socket
/// past it is closed with 4429 after `connection_init`, which is where its
/// credential becomes known.
const MAX_SOCKETS_PER_CALLER: usize = 8;

// Close code for a socket refused by a count limit.
const CLOSE_TOO_MANY: u16 = 4429;

fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

// Open GraphQL sockets per caller. An entry is removed when its count reaches
// zero, so the map holds only callers with a socket open.
static OPEN_SOCKETS: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<weaver_server_api_core::auth::CallerIdentity, usize>,
    >,
> = std::sync::LazyLock::new(Default::default);

// One open socket's place in its caller's count, given back when dropped.
struct SocketPlace {
    identity: weaver_server_api_core::auth::CallerIdentity,
}

impl SocketPlace {
    fn claim(identity: &weaver_server_api_core::auth::CallerIdentity) -> Option<Self> {
        let mut open = lock(&OPEN_SOCKETS);
        let count = open.entry(identity.clone()).or_default();
        if *count >= MAX_SOCKETS_PER_CALLER {
            return None;
        }
        *count += 1;
        Some(Self {
            identity: identity.clone(),
        })
    }
}

impl Drop for SocketPlace {
    fn drop(&mut self) {
        let mut open = lock(&OPEN_SOCKETS);
        if let Some(count) = open.get_mut(&self.identity) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.identity);
            }
        }
    }
}

// Whether `request` runs a subscription. A request that does not parse, or
// does not name one operation, is left to the schema to refuse.
fn starts_subscription(request: &mut graphql_turbo::Request) -> bool {
    let name = request.operation_name.clone();
    let Ok(document) = request.parsed_query() else {
        return false;
    };
    let mut operations = document.operations.iter();
    let operation = match name.as_deref() {
        Some(name) => operations
            .find(|(candidate, _)| candidate.is_some_and(|candidate| candidate.as_str() == name)),
        None => match (operations.next(), operations.next()) {
            (Some(only), None) => Some(only),
            _ => None,
        },
    };
    operation.is_some_and(|(_, operation)| {
        operation.node.ty == graphql_turbo::parser::types::OperationType::Subscription
    })
}

// The schema as one socket asks it: a subscribe past the socket's places is
// refused for that operation alone. A place is held by the subscription's
// stream, so it is given back whenever that is dropped: it ended by itself, it
// failed, the client stopped it, or the socket went away.
#[derive(Clone)]
struct SocketExecutor<E> {
    schema: E,
    places: Arc<Semaphore>,
}

impl<E: Executor> SocketExecutor<E> {
    fn new(schema: E) -> Self {
        Self {
            schema,
            places: Arc::new(Semaphore::new(MAX_LIVE_SUBSCRIPTIONS_PER_SOCKET)),
        }
    }
}

impl<E: Executor> Executor for SocketExecutor<E> {
    fn execute(&self, request: graphql_turbo::Request) -> impl Future<Output = Response> + Send {
        self.schema.execute(request)
    }

    fn execute_batch(
        &self,
        batch_request: BatchRequest,
    ) -> impl Future<Output = BatchResponse> + Send {
        self.schema.execute_batch(batch_request)
    }

    fn execute_stream(
        &self,
        mut request: graphql_turbo::Request,
        session_data: Option<Arc<Data>>,
    ) -> BoxStream<'static, Response> {
        if !starts_subscription(&mut request) {
            return self.schema.execute_stream(request, session_data);
        }
        let Ok(place) = self.places.clone().try_acquire_owned() else {
            return stream::once(ready(too_many_subscriptions())).boxed();
        };
        self.schema
            .execute_stream(request, session_data)
            .map(move |response| {
                let _held = &place;
                response
            })
            .boxed()
    }

    fn limit_mode(&self) -> LimitMode {
        self.schema.limit_mode()
    }
}

// The answer to a subscribe that finds the socket full, which the protocol
// sends as its one `error` message.
fn too_many_subscriptions() -> Response {
    Response::from_request_errors(vec![ServerError::new(
        format!(
            "Too many live subscriptions on this connection (limit {MAX_LIVE_SUBSCRIPTIONS_PER_SOCKET})"
        ),
        None,
    )])
}

#[derive(Clone)]
enum WebSocketCredential {
    Browser(HeaderMap),
    ApiKey(HeaderMap),
}

#[derive(Clone)]
struct WebSocketAuthorization {
    credential: WebSocketCredential,
    scope: CallerScope,
    identity: weaver_server_api_core::auth::CallerIdentity,
}

impl WebSocketAuthorization {
    async fn from_connection_init(
        request_auth: &super::RequestAuthContext,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
        payload: Option<&Value>,
    ) -> Result<Self, graphql_turbo::Error> {
        let credential = if let Some(key) = connection_init_api_key(payload)? {
            // Credentials sent in connection_init are machine credentials.
            // Remove upgrade credentials so the payload cannot accidentally
            // inherit a browser session or a different API key.
            let mut api_headers = headers.clone();
            api_headers.remove(header::AUTHORIZATION);
            api_headers.remove("x-api-key");
            api_headers.insert(
                header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| graphql_turbo::Error::new("Invalid authorization"))?,
            );
            WebSocketCredential::ApiKey(api_headers)
        } else {
            let mut browser_headers = headers.clone();
            if request_auth.security.authenticated_access_mode() {
                let csrf = init_field(payload, "csrf")
                    .and_then(text)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| graphql_turbo::Error::new("CSRF token required"))?;
                browser_headers.insert(
                    "x-weaver-csrf",
                    HeaderValue::from_str(csrf)
                        .map_err(|_| graphql_turbo::Error::new("Invalid CSRF token"))?,
                );
            }
            WebSocketCredential::Browser(browser_headers)
        };

        let caller = Self::resolve(request_auth, peer, &credential)
            .await
            .map_err(|_| graphql_turbo::Error::new("Browser session rejected"))?;
        Ok(Self {
            credential,
            scope: caller.scope,
            identity: caller.identity,
        })
    }

    async fn remains_active(
        &self,
        request_auth: &super::RequestAuthContext,
        peer: Option<SocketAddr>,
    ) -> bool {
        let Ok(caller) = Self::resolve(request_auth, peer, &self.credential).await else {
            return false;
        };
        caller.scope == self.scope && caller.identity == self.identity
    }

    async fn resolve(
        request_auth: &super::RequestAuthContext,
        peer: Option<SocketAddr>,
        credential: &WebSocketCredential,
    ) -> Result<super::auth::ResolvedCaller, StatusCode> {
        let headers = match credential {
            WebSocketCredential::Browser(headers) => {
                if request_auth.security.authenticated_access_mode() {
                    super::auth::validate_browser_csrf(
                        &request_auth.db,
                        &request_auth.security,
                        headers,
                    )
                    .await?;
                }
                headers
            }
            WebSocketCredential::ApiKey(headers) => {
                if let Some(caller) = super::auth::resolve_access_token(request_auth, headers).await
                {
                    return Ok(caller);
                }
                headers
            }
        };
        super::auth::resolve_caller(
            &request_auth.db,
            &request_auth.auth_cache,
            &request_auth.api_key_cache,
            request_auth.session_token.0.as_str(),
            &request_auth.security,
            super::auth::BrowserSessionPolicy::TrustedPeer(peer),
            headers,
        )
        .await
    }

    fn data(&self, peer: Option<SocketAddr>, headers: &HeaderMap) -> Data {
        let mut data = Data::default();
        data.insert(self.scope);
        data.insert(self.identity.clone());
        data.insert(
            weaver_server_api_types::auth::types::NetworkRequestSecurityContext {
                peer,
                headers: headers.clone(),
            },
        );
        data.insert(browser_origin(headers));
        data
    }
}

// A field of the `connection_init` payload. A payload that is not an object
// has none.
fn init_field<'a>(payload: Option<&'a Value>, name: &str) -> Option<&'a Value> {
    match payload? {
        Value::Object(fields) => fields.get(name),
        _ => None,
    }
}

fn text(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) => Some(text),
        _ => None,
    }
}

fn connection_init_api_key(payload: Option<&Value>) -> Result<Option<&str>, graphql_turbo::Error> {
    let authorization = match init_field(payload, "authorization") {
        Some(value) => Some(
            text(value)
                .and_then(|value| value.strip_prefix("Bearer "))
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| graphql_turbo::Error::new("Invalid authorization"))?,
        ),
        None => None,
    };
    let api_key = match init_field(payload, "api_key") {
        Some(value) => Some(
            text(value)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| graphql_turbo::Error::new("Invalid api_key"))?,
        ),
        None => None,
    };
    match (authorization, api_key) {
        (Some(authorization), Some(api_key)) if authorization != api_key => {
            Err(graphql_turbo::Error::new("Conflicting API key credentials"))
        }
        (Some(key), _) | (_, Some(key)) => Ok(Some(key)),
        (None, None) => Ok(None),
    }
}

// Room in a request body for the JSON or multipart framing around its largest
// value.
const BODY_FRAMING_BYTES: u64 = 1024 * 1024;

// The largest request body the endpoint reads. An NZB at the upload limit has
// to fit either way it can arrive: as base64 text inside the JSON (four
// characters for every three bytes), or as a multipart file next to the
// operation.
pub(super) fn body_limit(security: &weaver_server_core::security::RuntimeSecurityConfig) -> u64 {
    security
        .nzb_upload_limit_bytes
        .div_ceil(3)
        .saturating_mul(4)
        .saturating_add(BODY_FRAMING_BYTES)
}

// The library's limits on a body, none of them tighter than `limit`: the
// handler bounds the body itself, and what fits in it is read. Uploaded files
// are held in memory, so the body limit is also the bound on what one
// request's files can hold.
fn request_options(limit: u64) -> RequestOptions {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    RequestOptions::default()
        .max_json_size(limit)
        .max_json_values(limit)
        .allow_batch(false)
        // An upload needs no header beside its content type. Who may send one
        // is checked by the credential, not by this.
        .preflight_check(false)
        .multipart(
            MultipartOptions::default()
                .max_file_size(limit)
                .max_num_files(None)
                .max_upload_size(limit)
                .max_upload_memory(limit)
                .max_num_parts(limit)
                .max_header_size(limit)
                .max_num_headers(limit)
                .max_name_length(limit)
                .max_num_map_entries(limit)
                .max_num_map_paths(limit),
        )
}

pub(super) struct GraphqlErrorResponse(Box<axum::response::Response>);

impl From<axum::response::Response> for GraphqlErrorResponse {
    fn from(response: axum::response::Response) -> Self {
        Self(Box::new(response))
    }
}

impl IntoResponse for GraphqlErrorResponse {
    fn into_response(self) -> axum::response::Response {
        *self.0
    }
}

// Ends the reading of a body that ran past its limit.
#[derive(Debug)]
struct BodyPastLimit;

impl std::fmt::Display for BodyPastLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("request body too large")
    }
}

impl std::error::Error for BodyPastLimit {}

// The GraphQL request in `body`, read up to `limit` bytes. A declared length
// over the limit is refused before any of the body is read; a body that
// passes the limit as it arrives is cut off there.
async fn read_request(
    headers: &HeaderMap,
    body: axum::body::Body,
    limit: u64,
) -> Result<graphql_turbo::Request, GraphqlErrorResponse> {
    use graphql_turbo::futures_util::TryStreamExt;

    let too_large = || {
        super::coded_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            RefusalCode::RequestTooLarge,
            &format!("request body exceeds {limit} bytes"),
        )
    };
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|declared| declared > limit) {
        return Err(too_large().into());
    }
    let overflowed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut read = 0u64;
    let flag = overflowed.clone();
    let reader = body
        .into_data_stream()
        .map_err(std::io::Error::other)
        .and_then(move |chunk| {
            read = read.saturating_add(chunk.len() as u64);
            let past = read > limit;
            if past {
                flag.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            async move {
                if past {
                    Err(std::io::Error::other(BodyPastLimit))
                } else {
                    Ok(chunk)
                }
            }
        })
        .into_async_read();
    // A body that does not say it is multipart is read as JSON, whatever type
    // it names, if any.
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .filter(|value| is_multipart(value))
        .unwrap_or("application/json");
    let parsed =
        graphql_turbo::http::receive_body(Some(content_type), reader, request_options(limit)).await;
    match parsed {
        Ok(request) => Ok(request),
        Err(_) if overflowed.load(std::sync::atomic::Ordering::Relaxed) => Err(too_large().into()),
        Err(error) => Err(unreadable_request(&error).into()),
    }
}

fn is_multipart(content_type: &str) -> bool {
    content_type
        .split_once('/')
        .is_some_and(|(kind, _)| kind.trim().eq_ignore_ascii_case("multipart"))
}

// A body that is no GraphQL request is a 400 that says why in text, whatever
// is wrong with it.
fn unreadable_request(error: &ParseRequestError) -> axum::response::Response {
    let mut response = axum::response::Response::new(axum::body::Body::from(error.to_string()));
    *response.status_mut() = StatusCode::BAD_REQUEST;
    response
}

// The caller is resolved from the request's headers before any of its body
// is read, so a request that does not authenticate costs no body read.
pub(super) async fn graphql_handler(
    Extension(schema): Extension<WeaverSchema>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    req: axum::extract::Request,
) -> Result<GraphqlResponse, GraphqlErrorResponse> {
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    let (parts, body) = req.into_parts();
    let headers = parts.headers;
    let machine = match super::auth::resolve_script_run(&request_auth.db, &headers).await {
        Some(resolved) => Some(resolved),
        None => super::auth::resolve_access_token(&request_auth, &headers).await,
    };
    let resolved = match machine {
        Some(resolved) => resolved,
        None => super::auth::resolve_caller(
            &request_auth.db,
            &request_auth.auth_cache,
            &request_auth.api_key_cache,
            request_auth.session_token.0.as_str(),
            &request_auth.security,
            super::auth::BrowserSessionPolicy::TrustedPeer(peer),
            &headers,
        )
        .await
        .map_err(|status| super::refusal_response(super::Refused::Caller(status), &headers))?,
    };
    if !matches!(
        resolved.identity,
        weaver_server_api_core::auth::CallerIdentity::ApiKey(_)
            | weaver_server_api_core::auth::CallerIdentity::ScriptRun(_)
            | weaver_server_api_core::auth::CallerIdentity::OauthGrant(_)
    ) {
        super::auth::validate_browser_csrf(&request_auth.db, &request_auth.security, &headers)
            .await
            .map_err(|status| super::refusal_response(super::Refused::Caller(status), &headers))?;
    }
    let mut request = read_request(&headers, body, body_limit(&request_auth.security)).await?;
    request = request
        .data(browser_origin(&headers))
        .data(resolved.scope)
        .data(resolved.identity)
        .data(
            weaver_server_api_types::auth::types::NetworkRequestSecurityContext { peer, headers },
        );
    Ok(GraphqlResponse(schema.execute(request).await))
}

// The page a request comes from, which is where a passkey is made.
fn browser_origin(headers: &HeaderMap) -> weaver_server_api_types::auth::types::BrowserOrigin {
    weaver_server_api_types::auth::types::BrowserOrigin(
        super::auth::canonical_browser_origin(headers).ok(),
    )
}

// Whether the page that opened this socket is this application.
//
// Browsers always send `Origin` on a socket upgrade and page scripts cannot
// forge it; a request without one is a machine client, which carries its own
// credential rather than riding on a browser's cookies. The MCP endpoint
// admits the same origins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OriginSurface {
    GraphqlSocket,
    Mcp,
}

pub(super) fn upgrade_origin_allowed(
    surface: OriginSurface,
    auth: &super::RequestAuthContext,
    peer: Option<SocketAddr>,
    headers: &HeaderMap,
) -> bool {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let Some(origin) = origins.next() else {
        return true;
    };
    if origins.next().is_some() {
        return false;
    }
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    let request_host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .and_then(|host| HttpAuthority::parse(host).ok());
    let allowed =
        auth.security
            .is_websocket_origin_allowed(origin, request_host.as_ref(), peer, headers);
    if !allowed {
        match surface {
            OriginSurface::GraphqlSocket => tracing::warn!(
                origin,
                "refused a GraphQL socket opened from another origin; name this \
                 server's public host in WEAVER_HTTP_ALLOWED_HOSTS if a proxy rewrites Host"
            ),
            OriginSurface::Mcp => tracing::warn!(
                origin,
                "refused an MCP request sent from another origin; name this \
                 server's public host in WEAVER_HTTP_ALLOWED_HOSTS if a proxy rewrites Host"
            ),
        }
    }
    allowed
}

// Everything that can take a credential away, subscribed before the upgrade
// is authenticated so no change can slip between the check and the watch.
struct RevocationWatch {
    login: watch::Receiver<()>,
    api_keys: watch::Receiver<()>,
    trust: watch::Receiver<()>,
}

impl RevocationWatch {
    fn subscribe(auth: &super::RequestAuthContext) -> Self {
        Self {
            login: auth.auth_cache.subscribe(),
            api_keys: auth.api_key_cache.subscribe(),
            trust: auth.security.subscribe_trust_changes(),
        }
    }

    async fn changed(&mut self) {
        tokio::select! {
            _ = self.login.changed() => {}
            _ = self.api_keys.changed() => {}
            _ = self.trust.changed() => {}
        }
    }
}

pub(super) async fn ws_handler<E: Executor>(
    Extension(schema): Extension<E>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<axum::response::Response, StatusCode> {
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    let handshake = Arc::new(Mutex::new(Handshake::default()));
    let accepted = socket_options(
        handshake.clone(),
        request_auth.clone(),
        peer,
        headers.clone(),
    )
    .accept(&RequestHead::new("GET", "", &headers))
    .map_err(|refusal| refusal.status())?;
    // Authenticated sessions bind an exact Origin and CSRF token at init.
    // Legacy browser sessions still need the upgrade Host/origin defense.
    if !request_auth.security.authenticated_access_mode()
        && !upgrade_origin_allowed(OriginSurface::GraphqlSocket, &request_auth, peer, &headers)
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let changes = RevocationWatch::subscribe(&request_auth);
    Ok(ws
        .max_message_size(64 * 1024)
        .max_frame_size(64 * 1024)
        .protocols([accepted.protocol().sec_websocket_protocol()])
        .on_upgrade(move |socket| async move {
            serve_authenticated_websocket(
                socket,
                GraphqlConnection::new(schema, accepted, handshake),
                request_auth,
                peer,
                changes,
            )
            .await;
        })
        .into_response())
}

// How far the caller of a socket is known. The protocol hands over what
// `connection_init` carries and is told whether the socket goes on; what the
// client is told when it does not is decided here.
#[derive(Default)]
enum Handshake {
    // Nothing has asked to open the connection.
    #[default]
    Waiting,
    // `connection_init` came.
    Asked,
    Rejected,
    // The credential has as many sockets open as it may.
    Full,
    Admitted {
        authorization: WebSocketAuthorization,
        place: SocketPlace,
    },
}

// The library's part of a socket. The page a socket comes from and the time it
// takes to open are Weaver's to check, and a client is neither pinged nor
// timed.
fn socket_options(
    handshake: Arc<Mutex<Handshake>>,
    request_auth: super::RequestAuthContext,
    peer: Option<SocketAddr>,
    headers: HeaderMap,
) -> WebSocketOptions {
    WebSocketOptions::default()
        .origin_policy(OriginPolicy::any())
        .connection_init_timeout(None::<Duration>)
        .keepalive_interval(None::<Duration>)
        .write_timeout(None::<Duration>)
        .max_operations(MAX_OPERATIONS_PER_SOCKET)
        .on_connection_init(move |payload| {
            *lock(&handshake) = Handshake::Asked;
            let handshake = handshake.clone();
            let request_auth = request_auth.clone();
            let headers = headers.clone();
            async move {
                let (outcome, answer) = match WebSocketAuthorization::from_connection_init(
                    &request_auth,
                    peer,
                    &headers,
                    Some(&payload),
                )
                .await
                {
                    Err(error) => (Handshake::Rejected, Err(error)),
                    Ok(authorization) => match SocketPlace::claim(&authorization.identity) {
                        None => (
                            Handshake::Full,
                            Err(graphql_turbo::Error::new("Too many open connections")),
                        ),
                        Some(place) => {
                            let data = authorization.data(peer, &headers);
                            (
                                Handshake::Admitted {
                                    authorization,
                                    place,
                                },
                                Ok(data),
                            )
                        }
                    },
                };
                *lock(&handshake) = outcome;
                answer
            }
        })
}

// The protocol of one socket, which the library runs. It is given the client's
// messages and gives the answers, and never has the socket itself: that stays
// with the loop that watches the credential.
struct GraphqlConnection {
    handshake: Arc<Mutex<Handshake>>,
    messages: mpsc::Sender<WsFrame>,
    answers: mpsc::Receiver<WsMessage>,
    // Gone once the protocol has ended.
    serving: Option<BoxFuture<'static, ()>>,
}

impl GraphqlConnection {
    fn new(
        schema: impl Executor,
        accepted: AcceptedWebSocket,
        handshake: Arc<Mutex<Handshake>>,
    ) -> Self {
        let (messages, received) = mpsc::channel(MAX_PENDING_MESSAGES);
        let (sender, answers) = mpsc::channel(1);
        // The first message has to open the connection. Asked for a second one
        // when it did not, the client has no more to say.
        let first = (received, handshake.clone(), true);
        let frames = stream::unfold(first, |(mut received, handshake, is_first)| async move {
            if !is_first && matches!(*lock(&handshake), Handshake::Waiting) {
                return None;
            }
            let frame = received.recv().await?;
            Some((frame, (received, handshake, false)))
        });
        let transport = MessageTransport::new(
            frames,
            sender,
            |sender: mpsc::Sender<WsMessage>, message| async move {
                match sender.send(message).await {
                    Ok(()) => Ok(sender),
                    Err(_) => Err(WsClosed),
                }
            },
        );
        let serving = WebSocketConnection::new(SocketExecutor::new(schema), accepted)
            .serve(transport, &Runtime::tokio());
        Self {
            handshake,
            messages,
            answers,
            serving: Some(Box::pin(serving)),
        }
    }

    // `false` when more messages wait than may.
    fn receive(&self, message: Bytes) -> bool {
        self.messages.try_send(WsFrame::Message(message)).is_ok()
    }

    // The next answer, or `None` once the protocol has ended and all of its
    // answers were taken. Nothing is lost when this is dropped while it waits.
    async fn next(&mut self) -> Option<WsMessage> {
        if let Some(serving) = &mut self.serving {
            tokio::select! {
                biased;
                answer = self.answers.recv() => return answer,
                () = serving => {}
            }
            self.serving = None;
        }
        self.answers.recv().await
    }

    fn outcome(&self) -> Handshake {
        std::mem::replace(&mut *lock(&self.handshake), Handshake::Asked)
    }
}

async fn serve_authenticated_websocket(
    mut socket: WebSocket,
    mut graphql: GraphqlConnection,
    request_auth: super::RequestAuthContext,
    peer: Option<SocketAddr>,
    mut changes: RevocationWatch,
) {
    let initial = match tokio::time::timeout(
        Duration::from_secs(10),
        receive_graphql_message(&mut socket, &mut None),
    )
    .await
    {
        Ok(initial) => initial,
        Err(_) => {
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: 4408,
                    reason: "Connection initialization timeout".into(),
                })))
                .await;
            return;
        }
    };
    let Some(initial) = initial else {
        return;
    };
    if !graphql.receive(initial) {
        return;
    }
    let answer = graphql.next().await;
    // The place is held while the socket is served; every way out of this
    // function gives it back.
    let (authorization, place) = match graphql.outcome() {
        Handshake::Admitted {
            authorization,
            place,
        } => (authorization, place),
        Handshake::Waiting | Handshake::Asked => {
            close_unauthorized(&mut socket).await;
            return;
        }
        Handshake::Rejected => {
            if request_auth.security.authenticated_access_mode() {
                close_unauthorized(&mut socket).await;
            } else {
                // Preserve the legacy protocol's connection-init rejection.
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: 1002,
                        reason: "Invalid authorization".into(),
                    })))
                    .await;
            }
            return;
        }
        Handshake::Full => {
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: CLOSE_TOO_MANY,
                    reason: format!(
                        "Too many open connections for this credential (limit {MAX_SOCKETS_PER_CALLER})"
                    )
                    .into(),
                })))
                .await;
            return;
        }
    };
    let mut place = Some(place);
    if !authorization.remains_active(&request_auth, peer).await {
        close_unauthorized(&mut socket).await;
        return;
    }
    let Some(accepted) = answer else {
        return;
    };
    if !send_answer(&mut socket, accepted).await {
        return;
    }

    let mut recheck = tokio::time::interval(WEBSOCKET_AUTH_RECHECK_INTERVAL);
    recheck.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate tick; authentication has just completed above.
    recheck.tick().await;

    loop {
        tokio::select! {
            _ = changes.changed() => {
                if !authorization.remains_active(&request_auth, peer).await {
                    close_unauthorized(&mut socket).await;
                    return;
                }
            }
            _ = recheck.tick() => {
                if !authorization.remains_active(&request_auth, peer).await {
                    close_unauthorized(&mut socket).await;
                    return;
                }
            }
            message = receive_graphql_message(&mut socket, &mut place) => {
                let Some(message) = message else {
                    return;
                };
                if !authorization.remains_active(&request_auth, peer).await {
                    close_unauthorized(&mut socket).await;
                    return;
                }
                if !graphql.receive(message) {
                    let _ = socket.send(Message::Close(Some(CloseFrame {
                        code: CLOSE_TOO_MANY, reason: "Too many pending operations".into(),
                    }))).await;
                    return;
                }
            }
            answer = graphql.next() => {
                let Some(answer) = answer else {
                    return;
                };
                if !authorization.remains_active(&request_auth, peer).await {
                    close_unauthorized(&mut socket).await;
                    return;
                }
                if !send_answer(&mut socket, answer).await {
                    return;
                }
            }
        }
    }
}

// Whether the socket goes on after `answer`.
async fn send_answer(socket: &mut WebSocket, answer: WsMessage) -> bool {
    let (message, goes_on) = match answer {
        WsMessage::Text(text) => (Message::Text(text.into()), true),
        WsMessage::Ping => (Message::Ping(Bytes::new()), true),
        WsMessage::Pong(payload) => (Message::Pong(payload), true),
        WsMessage::Close(code, reason) => (
            Message::Close(Some(CloseFrame {
                code: code.code(),
                reason: reason.into(),
            })),
            false,
        ),
        // Only a transport that says it takes parts is given one.
        WsMessage::Part { .. } => return false,
    };
    socket.send(message).await.is_ok() && goes_on
}

// `place` is given back before a client's close is answered, so a client that
// has seen its socket closed can open the next one at once.
async fn receive_graphql_message(
    socket: &mut WebSocket,
    place: &mut Option<SocketPlace>,
) -> Option<Bytes> {
    loop {
        let message = socket.recv().await?.ok()?;
        match message {
            Message::Text(text) => return Some(text.into()),
            Message::Binary(bytes) => return Some(bytes),
            Message::Ping(payload) => {
                socket.send(Message::Pong(payload)).await.ok()?;
            }
            Message::Pong(_) => {}
            Message::Close(frame) => {
                drop(place.take());
                let _ = socket.send(Message::Close(frame)).await;
                return None;
            }
        }
    }
}

async fn close_unauthorized(socket: &mut WebSocket) {
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code: 4403,
            reason: "Forbidden".into(),
        })))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use graphql_turbo::value;
    use weaver_server_core::Database;
    use weaver_server_core::auth::repository::AuthRepositoryQueries;
    use weaver_server_core::auth::{ApiKeyCache, BrowserSession, LoginAuthCache, hash_api_key};
    use weaver_server_core::security::RuntimeSecurityConfig;

    struct Ready;

    #[graphql_turbo::Object]
    impl Ready {
        async fn ready(&self) -> bool {
            true
        }
    }

    struct Change;

    #[graphql_turbo::Object]
    impl Change {
        async fn text(
            &self,
            ctx: &graphql_turbo::Context<'_>,
            file: graphql_turbo::Upload,
        ) -> graphql_turbo::Result<String> {
            let file = file.value(ctx)?;
            let text = std::str::from_utf8(&file.content)?;
            Ok(format!("{}: {text}", file.filename))
        }
    }

    // A file sent as multipart, with no header beside its content type,
    // reaches the resolver whole and under its name.
    #[tokio::test]
    async fn an_uploaded_file_reaches_its_resolver() {
        const BOUNDARY: &str = "fixture-boundary";
        let part = |name: &str, body: &str| {
            format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name={name}\r\n\r\n{body}\r\n")
        };
        let mut body = part(
            "\"operations\"",
            r#"{"query":"mutation ($file: Upload!) { text(file: $file) }","variables":{"file":null}}"#,
        );
        body += &part("\"map\"", r#"{"0":["variables.file"]}"#);
        body += &part("\"0\"; filename=\"fixture.nzb\"", "<nzb/>");
        body += &format!("--{BOUNDARY}--\r\n");
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={BOUNDARY}")
                .parse()
                .unwrap(),
        );
        let Ok(request) = read_request(&headers, axum::body::Body::from(body), 64 * 1024).await
        else {
            panic!("the upload was refused");
        };
        let schema =
            graphql_turbo::Schema::new(Ready, Change, graphql_turbo::EmptySubscription).unwrap();
        let answer = schema.execute(request).await.into_result().unwrap();
        assert_eq!(answer.data, value!({ "text": "fixture.nzb: <nzb/>" }));
    }

    fn epoch_seconds() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    }

    fn hash_to_hex(value: &str) -> String {
        hash_api_key(value)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    fn browser_headers(token: &str, csrf: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            format!("weaver_session={token}").parse().unwrap(),
        );
        headers.insert(header::ORIGIN, "https://media.test".parse().unwrap());
        headers.insert("x-weaver-csrf", csrf.parse().unwrap());
        headers
    }

    fn request_auth(
        db: Database,
        security: RuntimeSecurityConfig,
    ) -> super::super::RequestAuthContext {
        super::super::RequestAuthContext {
            db,
            auth_cache: LoginAuthCache::default(),
            api_key_cache: ApiKeyCache::default(),
            session_token: super::super::SessionToken(Arc::new("process-token".into())),
            security: Arc::new(security),
            oauth: Default::default(),
        }
    }

    fn browser_session(token: &str, csrf: &str, expires_at: i64) -> BrowserSession {
        BrowserSession {
            token_hash: hash_to_hex(token),
            csrf_verifier: hash_to_hex(csrf),
            origin: "https://media.test".into(),
            client_ip: None,
            remembered: false,
            created_at: epoch_seconds(),
            expires_at,
            revoked_at: None,
            sign_in: weaver_server_core::auth::SignInMethod::Password,
        }
    }

    #[tokio::test]
    async fn already_open_browser_subscription_loses_access_after_revocation() {
        let db = Database::open_in_memory().unwrap();
        let security = RuntimeSecurityConfig::default();
        security.apply_stored_access_policy_revision(None, None, false);
        let token = "subscription-token";
        let csrf = "subscription-csrf";
        db.create_browser_session(&browser_session(token, csrf, epoch_seconds() + 60))
            .unwrap();
        let request_auth = request_auth(db.clone(), security);
        let peer = Some("127.0.0.1:49152".parse().unwrap());
        let authorization = WebSocketAuthorization::from_connection_init(
            &request_auth,
            peer,
            &browser_headers(token, csrf),
            Some(&value!({ "csrf": csrf })),
        )
        .await
        .unwrap();

        assert!(authorization.remains_active(&request_auth, peer).await);
        db.revoke_browser_session(&hash_to_hex(token), epoch_seconds())
            .unwrap();
        assert!(
            !authorization.remains_active(&request_auth, peer).await,
            "the live transport check must close an existing subscription after revocation"
        );
    }

    // A socket a paired device opened ends when the device is removed, and when
    // the app stops allowing other devices.
    #[tokio::test]
    async fn an_open_paired_device_subscription_loses_access_with_the_device() {
        use weaver_server_core::auth::{DevicePlatform, PairedDeviceQueries, hash_api_key};
        use weaver_server_core::security::DeviceSession;

        let db = Database::open_in_memory().unwrap();
        let mut security = RuntimeSecurityConfig::default();
        security.device_session = DeviceSession::Open {
            verifier: hash_to_hex("the app's own token"),
        };
        security.apply_stored_access_policy_revision(None, None, false);
        security.apply_stored_other_devices(Some("true"));
        let token = "a-paired-devices-token";
        let id = db
            .insert_paired_device(
                &hash_api_key(token),
                DevicePlatform::Iphone,
                epoch_seconds(),
            )
            .unwrap()
            .unwrap();
        let request_auth = request_auth(db.clone(), security.clone());
        let peer = Some("192.0.2.7:49152".parse().unwrap());
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "192.0.2.1:9090".parse().unwrap());
        headers.insert(header::ORIGIN, "http://192.0.2.1:9090".parse().unwrap());
        headers.insert(
            header::COOKIE,
            format!("weaver_paired={token}").parse().unwrap(),
        );
        let csrf = super::super::auth::paired_csrf_token(token);
        let authorization = WebSocketAuthorization::from_connection_init(
            &request_auth,
            peer,
            &headers,
            Some(&value!({ "csrf": csrf })),
        )
        .await
        .unwrap();
        assert!(authorization.remains_active(&request_auth, peer).await);

        security.apply_stored_other_devices(Some("false"));
        assert!(!authorization.remains_active(&request_auth, peer).await);
        security.apply_stored_other_devices(Some("true"));
        assert!(authorization.remains_active(&request_auth, peer).await);
        db.delete_paired_device(id).unwrap();
        assert!(!authorization.remains_active(&request_auth, peer).await);
    }

    #[tokio::test]
    async fn already_open_browser_subscription_loses_access_after_expiry() {
        let db = Database::open_in_memory().unwrap();
        let security = RuntimeSecurityConfig::default();
        security.apply_stored_access_policy_revision(None, None, false);
        let token = "expired-subscription-token";
        let csrf = "expired-subscription-csrf";
        let expires_at = epoch_seconds() + 3600;
        db.create_browser_session(&browser_session(token, csrf, expires_at))
            .unwrap();
        let request_auth = request_auth(db.clone(), security);
        let peer = Some("127.0.0.1:49152".parse().unwrap());
        let authorization = WebSocketAuthorization::from_connection_init(
            &request_auth,
            peer,
            &browser_headers(token, csrf),
            Some(&value!({ "csrf": csrf })),
        )
        .await
        .unwrap();
        assert!(
            authorization.remains_active(&request_auth, peer).await,
            "the subscription must be open before its expiry can close it"
        );

        // Expire the session under the open subscription by moving its expiry
        // into the past, not by waiting for the clock to reach it.
        db.set_browser_session_expiry(&hash_to_hex(token), epoch_seconds() - 1)
            .unwrap();
        assert!(
            !authorization.remains_active(&request_auth, peer).await,
            "the live transport check must close an existing subscription after expiry"
        );
    }
}
