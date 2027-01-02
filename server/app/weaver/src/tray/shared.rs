// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The parts of the Weaver desktop wrapper that are the same on every platform.
//
// Both wrappers supervise the same `weaver` server process, poll the same
// readiness surface, and answer the same question about which links belong
// inside the app window. Keeping those rules here is what keeps the
// platform modules down to window and menu plumbing, and it is the only way
// the two platforms can be relied on to behave identically.
#![allow(
    dead_code,
    reason = "the Windows and macOS wrappers each use a subset of this module, and neither is compiled on other platforms"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::desktop_proof::{ProofFault, ProofNonce, ProofSecret};
use crate::error::{DiskStep, OsStep, StartFailure, TrayError};
use graphql_turbo::resolver_utils::EnumType;
use weaver_server_api_types::jobs::types::QueueItemState;
use weaver_server_core::runtime::{
    log_delivery::{DeliveryGuard, LogDelivery},
    log_file::{LogCheckpoint, LogFilePolicy, open_log_delivery},
};
use weaver_server_disk::store::{self, Cause, Disk, Location};

// The port `weaver serve` is started on, and the port the wrapper expects the
// UI to answer on. Users who want a different port run the server themselves;
// the wrapper owns this one.
pub(crate) const DEFAULT_PORT: u16 = 9090;

// How long a start or restart waits for the server to answer before the
// wrapper reports the failure to the user.
pub(crate) const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(30);

// How long a stop waits after asking the server to exit — `SIGTERM` on Unix,
// a console Ctrl+C on Windows — before it kills the process. The server's own
// graceful teardown is what needs the time here; a process that ignores the
// request must not be able to strand the wrapper. One minute on every
// platform for a stop the user asked for, so the server's drain and database
// flush finish before a kill. A stop someone else bounds, as when the
// Windows session ends, passes its own shorter wait to `stop_within`.
#[cfg(any(unix, windows))]
pub(crate) const GRACEFUL_STOP_TIMEOUT: Duration = Duration::from_secs(60);

// The names the wrapper and the server are installed under. Both binaries
// ship in the same directory, which is what lets the wrapper find the server
// without a configured path.
#[cfg(windows)]
pub(crate) const SERVER_EXECUTABLE: &str = "weaver.exe";

#[cfg(windows)]
pub(crate) const WRAPPER_EXECUTABLE: &str = "weaver-tray.exe";
#[cfg(not(windows))]
pub(crate) const SERVER_EXECUTABLE: &str = "weaver";
#[cfg(not(windows))]
pub(crate) const WRAPPER_EXECUTABLE: &str = "weaver-tray";

// The origin the app window is allowed to stay inside.
pub(crate) fn app_origin(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

// The document the app window opens.
pub(crate) fn app_url(port: u16) -> String {
    format!("http://127.0.0.1:{port}/")
}

// Where the desktop wrapper keeps the server's configuration, database and
// logs. This is deliberately not the portable layout the tarball uses: a
// wrapper install writes to per-user application data, and a portable install
// writes beside itself, and the two must never collide.
#[cfg(windows)]
pub(crate) fn desktop_profile_dir() -> Result<PathBuf, TrayError> {
    let local_app_data = std::env::var_os("LOCALAPPDATA").ok_or(TrayError::ProfileRootUnset)?;
    Ok(desktop_profile_dir_from(Path::new(&local_app_data)))
}

#[cfg(target_os = "macos")]
pub(crate) fn desktop_profile_dir() -> Result<PathBuf, TrayError> {
    let home = std::env::var_os("HOME").ok_or(TrayError::ProfileRootUnset)?;
    Ok(desktop_profile_dir_from(
        &Path::new(&home).join("Library").join("Application Support"),
    ))
}

// The vendor/product suffix both platforms append to their per-user data
// root, split out so the layout can be asserted without an environment.
pub(crate) fn desktop_profile_dir_from(application_data: &Path) -> PathBuf {
    application_data.join("ScryerMedia").join("Weaver")
}

// Holds the version of the wrapper that last ran against this profile.
const LAST_RUN_VERSION_FILE: &str = "desktop-version";

// Record `version` as the wrapper that ran against this profile, and report
// whether a different one ran before it. A new profile has no earlier run to
// differ from. The answer is yes once per upgrade: a marker that cannot be
// written answers no, so the caller's work is never repeated on every start.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) fn note_version_change(profile_dir: &Path, version: &str) -> bool {
    let disk = Disk::local();
    let profile = Location::local(profile_dir);
    let marker = profile.join(LAST_RUN_VERSION_FILE);
    let previous = disk.read_to_string_blocking(&marker).ok();
    if previous.as_deref().map(str::trim) == Some(version) {
        return false;
    }
    // A profile that already has a server log was used by a wrapper too old
    // to leave a marker, and that is an upgrade too.
    let upgraded = previous.is_some()
        || disk
            .exists_blocking(&profile.join("logs").join("weaver.log"))
            .unwrap_or(false);
    disk.write_blocking(&marker, version.as_bytes()).is_ok() && upgraded
}

// Whether a navigation the app window is about to perform belongs in the
// user's browser instead.
//
// Only absolute `http`/`https` navigations are redirected. Everything else —
// `about:blank` while a webview initializes, `data:` and `blob:` documents
// the app itself creates, and schemes the platform webview already refuses —
// is left to the webview, because handing those to the shell would either do
// nothing or hand the user's shell a document the app generated.
pub(crate) fn opens_in_external_browser(app_origin: &str, url: &str) -> bool {
    match http_origin(url) {
        Some(origin) => !origin.eq_ignore_ascii_case(app_origin),
        None => false,
    }
}

// Whether a URL a page asked to open is an absolute `http`/`https` URL with a
// host part. Any other scheme names a program the shell would launch, so a
// page's request for one is dropped.
pub(crate) fn is_http_url(url: &str) -> bool {
    http_origin(url).is_some_and(|origin| !origin.ends_with("://"))
}

// The `scheme://authority` prefix of an absolute `http`/`https` URL.
//
// This is deliberately a prefix slice rather than a parsed origin: the
// comparison above is against a string this process built, so anything that
// is not byte-for-byte (case-insensitively) the same origin — a different
// port, a host alias, userinfo smuggled into the authority — is correctly
// treated as somewhere else.
pub(crate) fn http_origin(url: &str) -> Option<&str> {
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let authority_len = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    Some(&url[..scheme.len() + "://".len() + authority_len])
}

// Who is listening on the wrapper's port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PortHolder {
    // It proved it holds the secret of the server this wrapper started.
    Ours,
    // Nothing is listening.
    Free,
    // Something is listening and did not prove that, whatever it looks like.
    Foreign,
}

// Whether the wrapper may use what is on its port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PortUse {
    // The wrapper's own server, or a listener the user chose to open.
    Allowed,
    // A foreign listener nobody has asked the user about yet.
    AskFirst,
}

// The one answer to whether anything may be sent to the wrapper's port: the
// page load, the files handed to the page and the popover's session all ask
// here. Cloned into the threads and callbacks that need it.
#[derive(Clone)]
pub(crate) struct PortGate {
    port: u16,
    // How long one probe may take.
    patience: Duration,
    state: Arc<Mutex<GateState>>,
}

#[derive(Default)]
struct GateState {
    // The secret of the server last started, if one was.
    secret: Option<ProofSecret>,
    // The user chose to open the foreign listener. Held in memory only, and
    // forgotten once the port is seen free.
    opened: bool,
}

impl PortGate {
    fn new(port: u16) -> Self {
        Self {
            port,
            patience: PROBE_TIMEOUT,
            state: Arc::default(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // Ask the port who it is, with a nonce nobody has seen before.
    pub(crate) fn holder(&self) -> PortHolder {
        let Ok(nonce) = ProofNonce::generate() else {
            return PortHolder::Foreign;
        };
        let request = get_request(self.port, &nonce.question(), "application/octet-stream");
        match http_exchange(self.port, request.as_bytes(), self.patience) {
            Exchange::NotListening => {
                self.state().opened = false;
                PortHolder::Free
            }
            Exchange::NoAnswer => PortHolder::Foreign,
            Exchange::Answered(response) => {
                let proved = response.status == 200
                    && self
                        .state()
                        .secret
                        .as_ref()
                        .is_some_and(|secret| secret.proved_by(&nonce, &response.body));
                if proved {
                    PortHolder::Ours
                } else {
                    PortHolder::Foreign
                }
            }
        }
    }

    // Whether a foreign listener holds the port that the user has not chosen
    // to open.
    pub(crate) fn refuses(&self) -> bool {
        match self.holder() {
            PortHolder::Ours | PortHolder::Free => false,
            PortHolder::Foreign => !self.state().opened,
        }
    }

    // The user chose to open the foreign listener.
    pub(crate) fn open_foreign(&self) {
        self.state().opened = true;
    }

    // Whether there is a page to show. A proof is not enough: the listener is
    // bound, and the upgrade page up, before the web UI is there.
    pub(crate) fn ready(&self) -> bool {
        match self.holder() {
            PortHolder::Ours => {
                let request = get_request(self.port, "/", "text/html");
                matches!(
                    http_exchange(self.port, request.as_bytes(), self.patience),
                    Exchange::Answered(response) if response.status == 200
                )
            }
            PortHolder::Free => false,
            PortHolder::Foreign => self.state().opened,
        }
    }

    // Poll until there is a page to show, or the timeout expires.
    pub(crate) fn wait_until_ready(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.ready() {
                return true;
            }
            thread::sleep(Duration::from_millis(250));
        }
        false
    }
}

// What the user is asked about a foreign listener. Each platform adds its own
// two actions: open it, or quit.
pub(crate) fn foreign_listener_question(port: u16) -> String {
    format!("A Weaver or another program is already using port {port}.")
}

fn get_request(port: u16, target: &str, accept: &str) -> String {
    format!(
        "GET {target} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAccept: {accept}\r\nConnection: close\r\n\r\n"
    )
}

// How long one probe may take in all. Short: it runs on a timer while the
// splash screen is up and before each page load, and a server that takes
// longer than this is not ready.
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

// ---------------------------------------------------------------------------
// The queue snapshot the menu-bar popover shows
// ---------------------------------------------------------------------------

// The name of the browser session cookie the server hands a trusted loopback
// peer (`http::auth::SESSION_COOKIE_NAME`). The wrapper is a browser as far as
// the server is concerned, so it earns its access the same way.
const SESSION_COOKIE: &str = "weaver_session";

// How many queue items the popover shows. The popover is a glance, not the
// queue page.
pub(crate) const POPOVER_ROWS: usize = 5;

// The width of the popover, in points.
pub(crate) const POPOVER_WIDTH: f64 = 300.0;

// How long a popover fetch waits on the server before it gives up. Short: a
// hover that has already ended must not leave a socket open behind it.
const QUEUE_FETCH_TIMEOUT: Duration = Duration::from_millis(1500);

// A response body larger than this is a server the wrapper does not
// understand, not a queue snapshot.
const QUEUE_RESPONSE_LIMIT: usize = 1 << 20;

// The query the popover asks. Written as one line so the request body needs no
// escaping beyond the quoting below.
const QUEUE_QUERY: &str = "{ queueSnapshot { items { id displayTitle name state progressPercent phaseProgress { phase rateBps } } globalState { isPaused } } }";

// One queue item, reduced to what a menu-bar row can show.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct QueueRow {
    pub(crate) name: String,
    // The item state, in the casing a person reads rather than the casing the
    // schema uses.
    pub(crate) state: String,
    pub(crate) progress_percent: f64,
}

// Everything the popover draws.
//
// Only a queue has a status line: in the other states one would be invented.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PopoverContent {
    // No answer has come yet.
    Checking,
    // The server is not answering on the port at all.
    Offline,
    // Something is answering the port, but it did not give up a queue: this
    // peer is not one the install hands a session to — a fresh install that
    // trusts nobody yet, or a login-protected one — or the answer was not a
    // snapshot at all. Either way the window is where the user finds out.
    Unavailable,
    Queue { status: String, rows: Vec<QueueRow> },
}

impl PopoverContent {
    pub(crate) fn status(&self) -> Option<&str> {
        match self {
            Self::Queue { status, .. } => Some(status),
            Self::Checking | Self::Offline | Self::Unavailable => None,
        }
    }

    pub(crate) fn rows(&self) -> &[QueueRow] {
        match self {
            Self::Queue { rows, .. } => rows,
            Self::Checking | Self::Offline | Self::Unavailable => &[],
        }
    }

    // Shown instead of rows when there are none.
    pub(crate) fn message(&self) -> Option<&'static str> {
        match self {
            Self::Checking => Some("Checking Weaver…"),
            Self::Offline => Some("Weaver isn't running"),
            Self::Unavailable => Some("Queue unavailable — open Weaver"),
            Self::Queue { rows, .. } if rows.is_empty() => Some("Queue is empty"),
            Self::Queue { .. } => None,
        }
    }
}

// Ask the running server for the queue, reusing a session cookie across calls.
//
// The cookie is refreshed at most once per call: a second 401 means the server
// is never going to hand this peer a session, and retrying it on every hover
// would be a login attempt loop the user cannot see.
//
// The session goes only to the wrapper's own server, or to a listener the
// user opened; before any other it is dropped.
pub(crate) fn fetch_popover_content(
    gate: &PortGate,
    cookie: &mut Option<String>,
) -> PopoverContent {
    if gate.refuses() {
        *cookie = None;
        return PopoverContent::Unavailable;
    }
    let port = gate.port;
    if cookie.is_none() {
        *cookie = fetch_session_cookie(port);
    }
    let mut response = post_graphql(port, cookie.as_deref());
    if response.as_ref().is_some_and(|it| it.status == 401) {
        *cookie = fetch_session_cookie(port);
        if cookie.is_none() {
            return PopoverContent::Unavailable;
        }
        response = post_graphql(port, cookie.as_deref());
    }
    // Only a connection that never produced a response means the server is
    // gone; anything that answered is running, whatever it answered with.
    let Some(response) = response else {
        return PopoverContent::Offline;
    };
    if response.status != 200 {
        return PopoverContent::Unavailable;
    }
    std::str::from_utf8(&response.body)
        .ok()
        .and_then(popover_content_from_graphql)
        .unwrap_or(PopoverContent::Unavailable)
}

// Fetch the document the way a browser does, for the session cookie it sets.
fn fetch_session_cookie(port: u16) -> Option<String> {
    let request = get_request(port, "/", "text/html");
    let response = http_exchange(port, request.as_bytes(), QUEUE_FETCH_TIMEOUT).answer()?;
    set_cookie_value(&response.headers, SESSION_COOKIE)
}

fn post_graphql(port: u16, cookie: Option<&str>) -> Option<HttpResponse> {
    let body = format!(
        "{{\"query\":{}}}",
        json_string_literal(QUEUE_QUERY.trim_end())
    );
    let mut request = format!(
        "POST /graphql HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\
         Content-Type: application/json\r\nAccept: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(cookie) = cookie {
        request.push_str(&format!("Cookie: {SESSION_COOKIE}={cookie}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(&body);
    http_exchange(port, request.as_bytes(), QUEUE_FETCH_TIMEOUT).answer()
}

// What came of one request to the port.
enum Exchange {
    // No connection: nothing is listening.
    NotListening,
    // Connected, and no whole response came back in time.
    NoAnswer,
    Answered(HttpResponse),
}

impl Exchange {
    fn answer(self) -> Option<HttpResponse> {
        match self {
            Self::NotListening | Self::NoAnswer => None,
            Self::Answered(response) => Some(response),
        }
    }
}

// One request and one response on a connection the server closes, within
// `timeout` for the connection and again for the exchange.
//
// `Connection: close` is what makes reading to EOF a complete response, so
// this needs no keep-alive framing of its own.
#[expect(
    clippy::disallowed_methods,
    reason = "the tray asks the local Weaver over loopback"
)]
fn http_exchange(port: u16, request: &[u8], timeout: Duration) -> Exchange {
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    match TcpStream::connect_timeout(&address, timeout) {
        Ok(stream) => {
            ask_over(stream, request, timeout).map_or(Exchange::NoAnswer, Exchange::Answered)
        }
        Err(_) => Exchange::NotListening,
    }
}

fn ask_over(mut stream: TcpStream, request: &[u8], timeout: Duration) -> Option<HttpResponse> {
    // One deadline for the whole answer: a listener that sends a byte at a
    // time must not hold the caller.
    let deadline = Instant::now() + timeout;
    stream.set_write_timeout(Some(timeout)).ok()?;
    stream.write_all(request).ok()?;

    let mut raw = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        stream.set_read_timeout(Some(left)).ok()?;
        let read = stream.read(&mut chunk).ok()?;
        if read == 0 {
            break;
        }
        raw.extend_from_slice(&chunk[..read]);
        if raw.len() > QUEUE_RESPONSE_LIMIT {
            return None;
        }
    }
    parse_http_response(&raw)
}

// A response split into the three parts the wrapper reads.
#[derive(Debug, PartialEq)]
pub(crate) struct HttpResponse {
    pub(crate) status: u16,
    // Field names as received; every lookup here is case-insensitive.
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

// Split a raw response, decoding a chunked body if that is how it arrived.
//
// Only the two framings axum produces are handled — a declared length and
// chunked — because a response with neither is one this wrapper did not ask
// for.
pub(crate) fn parse_http_response(raw: &[u8]) -> Option<HttpResponse> {
    let split = raw
        .array_windows::<4>()
        .position(|window| window == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&raw[..split]).ok()?;
    let body = &raw[split + 4..];

    let mut lines = head.split("\r\n");
    let status = lines
        .next()?
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())?;
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_string(), value.trim().to_string()))
        .collect();

    let body = if header_value(&headers, "transfer-encoding")
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
    {
        decode_chunked(body)?
    } else {
        body.to_vec()
    };
    Some(HttpResponse {
        status,
        headers,
        body,
    })
}

// The first value for a header name, matched case-insensitively.
fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(field, _)| field.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

// The value of one named cookie across every `Set-Cookie` header.
pub(crate) fn set_cookie_value(headers: &[(String, String)], name: &str) -> Option<String> {
    headers
        .iter()
        .filter(|(field, _)| field.eq_ignore_ascii_case("set-cookie"))
        .find_map(|(_, value)| {
            let pair = value.split(';').next()?;
            let (field, cookie) = pair.split_once('=')?;
            (field.trim() == name && !cookie.trim().is_empty()).then(|| cookie.trim().to_string())
        })
}

// Reassemble a `Transfer-Encoding: chunked` body.
pub(crate) fn decode_chunked(body: &[u8]) -> Option<Vec<u8>> {
    let mut decoded = Vec::new();
    let mut rest = body;
    loop {
        let end = rest
            .array_windows::<2>()
            .position(|window| window == b"\r\n")?;
        let header = std::str::from_utf8(&rest[..end]).ok()?;
        // A chunk size may carry extensions after a semicolon; nothing here
        // uses them, but they are legal and must not be parsed as digits.
        let size = usize::from_str_radix(header.split(';').next()?.trim(), 16).ok()?;
        rest = rest.get(end + 2..)?;
        if size == 0 {
            return Some(decoded);
        }
        decoded.extend_from_slice(rest.get(..size)?);
        // The CRLF that terminates the chunk data.
        rest = rest.get(size + 2..)?;
    }
}

// A string as a JSON literal. The query is a program constant, so this only
// has to be correct, not fast.
fn json_string_literal(value: &str) -> String {
    let mut literal = String::with_capacity(value.len() + 2);
    literal.push('"');
    for character in value.chars() {
        match character {
            '"' => literal.push_str("\\\""),
            '\\' => literal.push_str("\\\\"),
            '\n' => literal.push_str("\\n"),
            '\r' => literal.push_str("\\r"),
            '\t' => literal.push_str("\\t"),
            control if (control as u32) < 0x20 => {
                literal.push_str(&format!("\\u{:04x}", control as u32));
            }
            other => literal.push(other),
        }
    }
    literal.push('"');
    literal
}

// Map a `queueSnapshot` response onto what the popover draws.
//
// Returns `None` only when the payload is not a queue snapshot at all. Unknown
// item states and missing optional fields are carried through: a state this
// build has never heard of must still show up as a row.
pub(crate) fn popover_content_from_graphql(body: &str) -> Option<PopoverContent> {
    #[derive(serde::Deserialize)]
    struct Envelope {
        data: Data,
    }
    #[derive(serde::Deserialize)]
    struct Data {
        #[serde(rename = "queueSnapshot")]
        queue_snapshot: Snapshot,
    }
    #[derive(serde::Deserialize)]
    struct Snapshot {
        #[serde(default)]
        items: Vec<Item>,
        #[serde(rename = "globalState")]
        global_state: Option<GlobalState>,
    }
    #[derive(serde::Deserialize)]
    struct GlobalState {
        #[serde(rename = "isPaused", default)]
        is_paused: bool,
    }
    #[derive(serde::Deserialize)]
    struct Item {
        #[serde(rename = "displayTitle", default)]
        display_title: String,
        #[serde(default)]
        name: String,
        #[serde(default)]
        state: ItemState,
        #[serde(rename = "progressPercent", default)]
        progress_percent: f64,
        #[serde(rename = "phaseProgress", default)]
        phase_progress: Vec<Phase>,
    }
    #[derive(serde::Deserialize)]
    struct Phase {
        #[serde(rename = "rateBps", default)]
        rate_bps: Option<f64>,
    }

    let envelope: Envelope = weaver_json::from_str(body).ok()?;
    let snapshot = envelope.data.queue_snapshot;
    let is_paused = snapshot
        .global_state
        .is_some_and(|global_state| global_state.is_paused);

    let speed: f64 = snapshot
        .items
        .iter()
        .filter(|item| item.state.downloading())
        .flat_map(|item| item.phase_progress.iter())
        .filter_map(|phase| phase.rate_bps)
        .filter(|rate| rate.is_finite() && *rate > 0.0)
        .sum();
    let status = queue_status_line(
        is_paused,
        snapshot.items.iter().map(|item| &item.state),
        speed,
    );

    let rows: Vec<QueueRow> = snapshot
        .items
        .iter()
        .take(POPOVER_ROWS)
        .map(|item| QueueRow {
            name: row_name(&item.display_title, &item.name),
            state: humanize_state(&item.state.word),
            progress_percent: clamp_percent(item.progress_percent),
        })
        .collect();
    Some(PopoverContent::Queue { status, rows })
}

// An item's state as the server sent it: the state it names, when this
// wrapper knows it, and the word a row shows.
#[derive(Default, serde::Deserialize)]
#[serde(from = "String")]
struct ItemState {
    known: Option<QueueItemState>,
    word: String,
}

impl From<String> for ItemState {
    fn from(word: String) -> Self {
        let known = QueueItemState::NAMES
            .iter()
            .zip(QueueItemState::VALUES)
            .find(|(name, _)| word.eq_ignore_ascii_case(name))
            .map(|(_, state)| *state);
        Self { known, word }
    }
}

impl ItemState {
    // Whether bytes are moving. `FINALIZING_DOWNLOAD` counts: the last
    // articles of a job are still arriving while it is set.
    fn downloading(&self) -> bool {
        use QueueItemState as State;
        match self.known {
            Some(State::Downloading | State::FetchingRepairData | State::FinalizingDownload) => {
                true
            }
            Some(
                State::AwaitingQueueScripts
                | State::Queued
                | State::Checking
                | State::Verifying
                | State::Repairing
                | State::Extracting
                | State::Finalizing
                | State::PostProcessing
                | State::Completed
                | State::Failed
                | State::Paused
                | State::FetchingMetadata
                | State::CheckingFiles
                | State::Seeding
                | State::Stalled,
            )
            | None => false,
        }
    }
}

// The one line above the rows.
fn queue_status_line<'a>(
    is_paused: bool,
    states: impl Iterator<Item = &'a ItemState>,
    speed_bytes_per_sec: f64,
) -> String {
    let mut any = false;
    let mut downloading = false;
    for state in states {
        any = true;
        downloading |= state.downloading();
    }
    if is_paused {
        "Paused".to_string()
    } else if downloading {
        format!("Downloading — {}", format_speed(speed_bytes_per_sec))
    } else if any {
        "Queued".to_string()
    } else {
        "Idle".to_string()
    }
}

// `displayTitle` is what the queue page shows; `name` is the fallback for a
// job whose release has not been parsed yet.
fn row_name(display_title: &str, name: &str) -> String {
    for candidate in [display_title, name] {
        let candidate = candidate.trim();
        if !candidate.is_empty() {
            return candidate.to_string();
        }
    }
    "Untitled".to_string()
}

// `FETCHING_REPAIR_DATA` is not a label. Unknown states go through the same
// transformation rather than being dropped.
fn humanize_state(state: &str) -> String {
    let words = state.trim().replace('_', " ").to_ascii_lowercase();
    let mut characters = words.chars();
    match characters.next() {
        Some(first) => first.to_uppercase().collect::<String>() + characters.as_str(),
        None => "Unknown".to_string(),
    }
}

fn clamp_percent(percent: f64) -> f64 {
    if percent.is_finite() {
        percent.clamp(0.0, 100.0)
    } else {
        0.0
    }
}

// The byte scale the web UI uses (`SpeedDisplay.tsx`), so a speed read in the
// menu bar and the same speed read in the window agree.
pub(crate) fn format_bytes(bytes: f64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    if !bytes.is_finite() || bytes <= 0.0 {
        return "0 B".to_string();
    }
    #[allow(
        clippy::cast_possible_truncation,
        reason = "the exponent is clamped to the unit table before it is used"
    )]
    let index = (bytes.log(1024.0).floor() as i32).clamp(0, UNITS.len() as i32 - 1);
    let value = bytes / 1024f64.powi(index);
    if index == 0 {
        format!("{value:.0} {}", UNITS[0])
    } else {
        format!("{value:.1} {}", UNITS[index as usize])
    }
}

pub(crate) fn format_speed(bytes_per_sec: f64) -> String {
    format!("{}/s", format_bytes(bytes_per_sec))
}

// The secondary line under a row's progress bar.
pub(crate) fn row_detail(row: &QueueRow) -> String {
    format!("{} · {}%", row.state, row.progress_percent.round())
}

use crate::bundle_relaunch::is_bundle_relaunch_exit;

// What one poll of the supervised server found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SupervisedServer {
    // Still running, or never owned by this wrapper.
    Running,
    // The server applied an application-bundle upgrade and asked the wrapper
    // to relaunch the app from the replaced bundle.
    RelaunchRequested,
    // The server exited for some other reason.
    Exited(ExitStatus),
}

// The `.app` bundle the running wrapper was launched from, if it was.
//
// Derived from this process's own path rather than anything the server said,
// so a relaunch can only ever target the bundle the user actually started.
#[cfg(target_os = "macos")]
pub(crate) fn running_app_bundle() -> Option<PathBuf> {
    let wrapper = std::env::current_exe().ok()?;
    let resolved = Disk::local()
        .canonicalize_blocking(&Location::local(wrapper.as_path()))
        .ok()
        .and_then(|at| at.into_local().ok())
        .unwrap_or(wrapper);
    application_updater::installation::macos_app_bundle_path(&resolved).map(Path::to_path_buf)
}

// Start the updated bundle once this wrapper has exited.
//
// The wrapper holds the single-instance lock until its process ends, and a
// second instance that finds the lock taken hands off to the first and exits.
// Opening the bundle directly would race this wrapper's own shutdown and, when
// it lost, leave nothing running. So a detached shell waits for this process
// to go, then opens the bundle. The bundle path travels as an argument, never
// as script text.
#[cfg(target_os = "macos")]
pub(crate) fn relaunch_app_bundle(bundle: &Path) -> Result<(), TrayError> {
    const WAIT_THEN_OPEN: &str = "while /bin/kill -0 \"$1\" 2>/dev/null; do /bin/sleep 0.2; done; exec /usr/bin/open -n \"$2\"";
    Command::new("/bin/sh")
        .arg("-c")
        .arg(WAIT_THEN_OPEN)
        .arg("weaver-relaunch")
        .arg(std::process::id().to_string())
        .arg(bundle)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|error| TrayError::os(OsStep::Relaunch(bundle.to_path_buf()), error))
}

// The `weaver` server process the wrapper owns.
//
// The wrapper is the parent of the server it started, so this is also what
// guarantees the server goes away when the user quits the wrapper. A server
// it did not start is used only once the user has chosen to open it, and the
// wrapper then simply has no child to supervise.
pub(crate) struct ServerSupervisor {
    profile_dir: PathBuf,
    gate: PortGate,
    server: Option<Child>,
    setup_code: Arc<Mutex<Option<String>>>,
    // The active offset and rotation sequence when the server started, so a failed
    // start is reported with its own error rather than an earlier run's.
    log_checkpoint: LogCheckpoint,
    stderr_log: Option<(LogDelivery, DeliveryGuard)>,
    stderr_readers: Vec<std::sync::mpsc::Receiver<()>>,
    // The owned server exited asking for a bundle relaunch, and whichever
    // path reaped it was not the supervision poll. Held until the poll
    // reports it, so a start or readiness wait that happens to reap the exit
    // first cannot turn the relaunch into an ordinary server restart.
    relaunch_pending: bool,
    // The kill-on-close job every server this wrapper starts runs in, created
    // with the first one and held until the wrapper exits. Closing it — by
    // exiting, crashing or being ended — takes the server with it.
    #[cfg(windows)]
    job: Option<crate::windows_process::KillOnCloseJob>,
}

// Reads the server's stderr to its end. Setup codes are kept for the UI;
// everything else is copied to the capture file and to the wrapper's own
// stderr, which has somewhere to go when the wrapper runs from a console.
fn forward_server_stderr(
    stderr: impl Read,
    setup_code: Arc<Mutex<Option<String>>>,
    capture: Option<LogDelivery>,
) {
    let mut captured = false;
    for line in BufReader::new(stderr).lines() {
        let Ok(line) = line else { break };
        if let Some(code) = parse_setup_code_line(&line) {
            if !captured {
                *setup_code.lock().expect("setup code lock poisoned") = Some(code);
                captured = true;
            }
            continue;
        }
        if let Some(capture) = capture.as_ref() {
            let mut capture = capture.make_writer();
            let _ = writeln!(capture, "{line}");
        }
        let _ = writeln!(std::io::stderr(), "{line}");
    }
}

// The exit status with the raw code in hex beside it: on Windows a crash
// exits with an NTSTATUS, which the decimal rendering hides.
fn describe_exit(status: ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("{status} (0x{:08X})", code as u32),
        None => status.to_string(),
    }
}

fn wrapper_timestamp() -> String {
    wrapper_stamp(&weaver_server_core::local_zone::now())
}

fn wrapper_stamp(now: &jiff::ZonedDateTime) -> String {
    use weaver_server_core::date_text::{Fraction, UtcMark, rfc3339_zoned};
    rfc3339_zoned(now, Fraction::Millis, UtcMark::Z)
}

fn parse_setup_code_line(line: &str) -> Option<String> {
    weaver_server_core::auth::find_setup_code(line).map(str::to_string)
}

impl ServerSupervisor {
    pub(crate) fn new(profile_dir: PathBuf, port: u16) -> Self {
        Self {
            profile_dir,
            gate: PortGate::new(port),
            server: None,
            setup_code: Arc::new(Mutex::new(None)),
            log_checkpoint: LogCheckpoint::default(),
            stderr_log: None,
            stderr_readers: Vec::new(),
            relaunch_pending: false,
            #[cfg(windows)]
            job: None,
        }
    }

    pub(crate) fn profile_dir(&self) -> &Path {
        &self.profile_dir
    }

    pub(crate) fn logs_dir(&self) -> PathBuf {
        self.profile_dir.join("logs")
    }

    fn log_file(&self) -> PathBuf {
        self.logs_dir().join("weaver.log")
    }

    // Where the owned server's stderr lands. The server logs to `weaver.log`
    // itself; what reaches stderr is the runtime's own last words — a panic's
    // default report, "memory allocation of N bytes failed", "thread 'x' has
    // overflowed its stack" — none of which go through the logger, and none
    // of which survive being forwarded to a windowless wrapper's stderr. The
    // exit status the wrapper observes is recorded here too, so a server that
    // died without a word at least leaves its exit code.
    fn stderr_log_file(&self) -> PathBuf {
        weaver_server_core::runtime::log_buffer::stderr_capture_path(&self.log_file())
    }

    // One writer survives child restarts; all producers share its event queue.
    fn open_stderr_log(&mut self) -> Option<LogDelivery> {
        if self.stderr_log.is_none() {
            let policy = LogFilePolicy::from_env().ok()?;
            self.stderr_log = open_log_delivery(&self.stderr_log_file(), policy, "stderr").ok();
        }
        self.stderr_log.as_ref().map(|(writer, _)| writer.clone())
    }

    pub(crate) fn shutdown_logging(&mut self) {
        if let Some((_, guard)) = self.stderr_log.take() {
            guard.shutdown_after(std::mem::take(&mut self.stderr_readers));
        }
    }

    // Records how the owned server exited, next to whatever it said last.
    fn record_server_exit(&mut self, status: ExitStatus) {
        if is_bundle_relaunch_exit(status) {
            self.relaunch_pending = true;
        }
        let Some(capture) = self.open_stderr_log() else {
            return;
        };
        let _ = writeln!(
            capture.make_writer(),
            "{} [wrapper] the server exited: {}",
            wrapper_timestamp(),
            describe_exit(status)
        );
    }

    pub(crate) fn port(&self) -> u16 {
        self.gate.port
    }

    pub(crate) fn gate(&self) -> PortGate {
        self.gate.clone()
    }

    pub(crate) fn take_setup_code(&self) -> Option<String> {
        self.setup_code.lock().ok()?.take()
    }

    // Create the profile the server is about to be pointed at. The server
    // creates its own subdirectories, but it is started with an explicit log
    // file path, and it cannot create the directory that path lives in.
    pub(crate) fn ensure_profile_dirs(&self) -> Result<(), TrayError> {
        Disk::local()
            .create_dir_all_blocking(&Location::local(self.logs_dir()))
            .map_err(|error| {
                TrayError::disk(DiskStep::CreateProfile(self.profile_dir.clone()), error)
            })
    }

    // Start the server unless one this wrapper started is running, or the
    // user opened what holds the port.
    //
    // Returning early on those is what makes this idempotent for every
    // caller — menu item, window open, and login start all funnel through
    // here — but it is also why a caller that has just torn the server down
    // must wait for the old process to disappear first.
    pub(crate) fn start(&mut self) -> Result<PortUse, TrayError> {
        LogFilePolicy::from_env()?;
        if let Some(child) = self.server.as_mut() {
            match child.try_wait() {
                // Its own start-up decides what becomes of it. Until it
                // serves it can prove nothing, and that is no stranger.
                Ok(None) => return Ok(PortUse::Allowed),
                Ok(Some(status)) => {
                    self.record_server_exit(status);
                    self.server = None;
                }
                Err(error) => {
                    return Err(TrayError::os(OsStep::CheckServer, error));
                }
            }
        }
        // The replaced bundle has to be relaunched as a whole; a server
        // started here would run under a wrapper whose binary is gone.
        if self.relaunch_pending {
            return Err(TrayError::RelaunchPending);
        }
        match self.gate.holder() {
            PortHolder::Ours => return Ok(PortUse::Allowed),
            // Spawning a server here would only make it fail to bind.
            PortHolder::Foreign => return Ok(self.foreign_port_use()),
            PortHolder::Free => {}
        }

        let server_executable = self.server_executable()?;
        let log_file = self.log_file();
        self.log_checkpoint = LogCheckpoint::capture(&log_file);
        let secret = ProofSecret::generate()?;
        let mut command = build_server_command(
            &server_executable,
            &self.profile_dir,
            &log_file,
            self.gate.port,
            &secret,
        )?;
        configure_server_command(&mut command);
        self.setup_code = Arc::new(Mutex::new(None));
        let mut child = command
            .spawn()
            .map_err(|error| TrayError::os(OsStep::StartServer(server_executable), error))?;
        self.gate.state().secret = Some(secret);
        #[cfg(windows)]
        let contained = self.contain_in_job(&child);
        if let Some(stderr) = child.stderr.take() {
            let setup_code = self.setup_code.clone();
            let capture = self.open_stderr_log();
            if let Some(capture) = capture.as_ref() {
                let mut capture = capture.make_writer();
                let _ = writeln!(
                    capture,
                    "{} [wrapper] started the server (pid {})",
                    wrapper_timestamp(),
                    child.id()
                );
                // The server still runs without the job; it only loses the
                // guarantee that it stops with the wrapper, so this is a note
                // in the capture rather than a failed start.
                #[cfg(windows)]
                if let Err(error) = &contained {
                    let _ = writeln!(capture, "{} [wrapper] {error}", wrapper_timestamp());
                }
            }
            self.stderr_readers.retain(|reader| {
                matches!(reader.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty))
            });
            let (finished, completion) = std::sync::mpsc::channel();
            self.stderr_readers.push(completion);
            thread::spawn(move || {
                forward_server_stderr(stderr, setup_code, capture);
                let _ = finished.send(());
            });
        }
        self.server = Some(child);
        Ok(PortUse::Allowed)
    }

    fn foreign_port_use(&self) -> PortUse {
        if self.gate.state().opened {
            PortUse::Allowed
        } else {
            PortUse::AskFirst
        }
    }

    // Put a just-spawned server in the wrapper's kill-on-close job, creating
    // the job with the first server.
    #[cfg(windows)]
    fn contain_in_job(&mut self, child: &Child) -> Result<(), TrayError> {
        if self.job.is_none() {
            self.job = Some(crate::windows_process::KillOnCloseJob::create()?);
        }
        match self.job.as_ref() {
            Some(job) => job.assign(child),
            None => Ok(()),
        }
    }

    // Stop the server this wrapper started. A server it did not start is left
    // alone: it belongs to whoever ran it.
    pub(crate) fn stop(&mut self) -> Result<(), TrayError> {
        #[cfg(any(unix, windows))]
        return self.stop_within(GRACEFUL_STOP_TIMEOUT);
        #[cfg(not(any(unix, windows)))]
        self.stop_within(Duration::ZERO)
    }

    // `stop`, giving the server `wait` to exit on its own before it is
    // killed: for a stop someone else puts a shorter limit on.
    #[cfg_attr(not(any(unix, windows)), allow(unused_variables))]
    pub(crate) fn stop_within(&mut self, wait: Duration) -> Result<(), TrayError> {
        let Some(mut child) = self.server.take() else {
            return Ok(());
        };
        *self.setup_code.lock().expect("setup code lock poisoned") = None;
        if child
            .try_wait()
            .map_err(|error| TrayError::os(OsStep::CheckServer, error))?
            .is_none()
        {
            #[cfg(any(unix, windows))]
            if request_graceful_stop(&mut child, wait)? {
                return Ok(());
            }
            child
                .kill()
                .map_err(|error| TrayError::os(OsStep::StopServer, error))?;
            child
                .wait()
                .map_err(|error| TrayError::os(OsStep::AwaitServerExit, error))?;
        }
        Ok(())
    }

    // Stop and start again, from a user action.
    pub(crate) fn restart(&mut self) -> Result<PortUse, TrayError> {
        self.stop()?;
        match self.start()? {
            PortUse::Allowed => self.wait_until_ready(),
            PortUse::AskFirst => Ok(PortUse::AskFirst),
        }
    }

    // Wait for the server to answer. An owned server that exits first is
    // reported with the error it logged: a server that cannot start says why
    // in its log, and waiting out the timeout would only hide it. One that
    // exited because another program took the port first is that program's
    // question for the user.
    pub(crate) fn wait_until_ready(&mut self) -> Result<PortUse, TrayError> {
        let deadline = Instant::now() + SERVER_READY_TIMEOUT;
        loop {
            if self.gate.ready() {
                return Ok(PortUse::Allowed);
            }
            if let Some(status) = self.exited_server()? {
                if self.relaunch_pending {
                    return Err(TrayError::RelaunchPending);
                }
                return match self.gate.holder() {
                    PortHolder::Foreign => Ok(self.foreign_port_use()),
                    PortHolder::Ours | PortHolder::Free => Err(self.start_failure(status)),
                };
            }
            if Instant::now() >= deadline {
                return Err(TrayError::ServerNotReady {
                    port: self.gate.port,
                });
            }
            thread::sleep(Duration::from_millis(250));
        }
    }

    // What the supervised server is doing right now.
    //
    // This is the whole of the server→wrapper channel for a bundle upgrade.
    // It is deliberately not a socket, a port or a file: the only thing read
    // here is the exit status of a child *this process started*, which cannot
    // be produced by anything else on the machine, needs no authentication of
    // its own, and adds no listening surface.
    pub(crate) fn poll_supervised_server(&mut self) -> Result<SupervisedServer, TrayError> {
        if std::mem::take(&mut self.relaunch_pending) {
            return Ok(SupervisedServer::RelaunchRequested);
        }
        match self.exited_server()? {
            None => Ok(SupervisedServer::Running),
            Some(status) if is_bundle_relaunch_exit(status) => {
                self.relaunch_pending = false;
                Ok(SupervisedServer::RelaunchRequested)
            }
            Some(status) => Ok(SupervisedServer::Exited(status)),
        }
    }

    // How the owned server exited, once it has.
    fn exited_server(&mut self) -> Result<Option<ExitStatus>, TrayError> {
        let Some(child) = self.server.as_mut() else {
            return Ok(None);
        };
        let status = child
            .try_wait()
            .map_err(|error| TrayError::os(OsStep::CheckServer, error))?;
        if let Some(status) = status {
            self.record_server_exit(status);
            self.server = None;
        }
        Ok(status)
    }

    fn start_failure(&self, status: ExitStatus) -> TrayError {
        let log_file = self.log_file();
        let reason = last_logged_error(&log_file, &self.log_checkpoint)
            .map_or(StartFailure::Exited(status), StartFailure::Logged);
        TrayError::ServerNotStarted { reason, log_file }
    }

    // Wait for the running server to disappear, bounded so a process that
    // never exits cannot strand the wrapper. The owned child is the reliable
    // signal; when the wrapper does not own one, the port it was using still
    // being held is the only evidence left. Falls back to the kill path on timeout.
    pub(crate) fn wait_for_exit(&mut self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            match self.server.as_mut() {
                Some(child) => match child.try_wait() {
                    Ok(Some(status)) => {
                        self.record_server_exit(status);
                        self.server = None;
                        return;
                    }
                    Ok(None) => {}
                    Err(_) => break,
                },
                None => {
                    let gone = match self.gate.holder() {
                        PortHolder::Ours => false,
                        PortHolder::Free => true,
                        // Not one the wrapper was using.
                        PortHolder::Foreign => self.foreign_port_use() == PortUse::AskFirst,
                    };
                    if gone {
                        return;
                    }
                }
            }
            thread::sleep(Duration::from_millis(250));
        }
        let _ = self.stop();
    }

    // The server ships beside the wrapper, so its path is derived rather than
    // searched: picking up a `weaver` from `PATH` would silently run a
    // different install than the one the user launched.
    fn server_executable(&self) -> Result<PathBuf, TrayError> {
        let wrapper = std::env::current_exe()
            .map_err(|error| TrayError::os(OsStep::ResolveWrapper, error))?;
        let server = wrapper.with_file_name(SERVER_EXECUTABLE);
        if !is_plain_file(&server) {
            return Err(TrayError::ServerMissing(server));
        }
        Ok(server)
    }
}

// Whether `path` leads to a regular file.
pub(crate) fn is_plain_file(path: &Path) -> bool {
    Disk::local()
        .stat_blocking(&Location::local(path))
        .is_ok_and(|stat| stat.is_plain_file())
}

// How much of the end of the log a failed start reads. The error that
// stopped the server is the last thing it wrote.
const LOG_TAIL_BYTES: u64 = 64 * 1024;

// Search this launch's tails even if its active log was rotated while starting.
fn last_logged_error(log_file: &Path, checkpoint: &LogCheckpoint) -> Option<String> {
    checkpoint
        .tails(log_file, LOG_TAIL_BYTES as usize)
        .iter()
        .find_map(|tail| tail.lines().rev().find_map(logged_error_message))
}

// The message of a log line written at ERROR, without its timestamp, level
// and target.
fn logged_error_message(line: &str) -> Option<String> {
    let (timestamp, rest) = line.split_once(" ERROR ")?;
    // The level follows the timestamp; a line whose message mentions ERROR
    // has more than a timestamp before it.
    if timestamp.contains(' ') {
        return None;
    }
    // The target is a module path, so it has no spaces.
    let message = match rest.split_once(": ") {
        Some((target, message)) if !target.contains(' ') => message,
        _ => rest,
    };
    Some(message.trim().to_string())
}

// Folders an uninstall keeps while they hold anything: the download and
// script folders default to living in the profile, and what is in them is
// the user's.
const KEPT_PROFILE_FOLDERS: [&str; 3] = ["complete", "intermediate", "scripts"];

// Remove the desktop profile — the database, logs, WebView2 data and every
// other file Weaver keeps there — except download and script folders that
// hold anything. The profile and its vendor folder go too once empty.
// Returns what could not be removed.
pub(crate) fn remove_desktop_profile(profile_dir: &Path) -> Vec<TrayError> {
    let disk = Disk::local();
    let profile = Location::local(profile_dir);
    let entries = match disk.list_blocking(&profile) {
        Ok(entries) => entries,
        Err(error) if error.cause() == Cause::NotFound => return Vec::new(),
        Err(error) => {
            return vec![TrayError::disk(DiskStep::ReadProfile(profile), error)];
        }
    };
    let mut problems = Vec::new();
    for entry in entries.flatten() {
        let at = entry.at();
        let kept = entry.name().to_str().is_some_and(|name| {
            KEPT_PROFILE_FOLDERS
                .iter()
                .any(|kept| name.eq_ignore_ascii_case(kept))
        });
        if kept {
            // Refused, as intended, while the folder holds anything.
            let _ = disk.remove_dir_blocking(&at);
            continue;
        }
        match remove_entry(disk, &at) {
            Ok(()) => {}
            Err(error) if error.cause() == Cause::NotFound => {}
            Err(error) => {
                problems.push(TrayError::disk(
                    DiskStep::RemoveProfileEntry(at.into_owned()),
                    error,
                ));
            }
        }
    }
    let _ = disk.remove_dir_blocking(&profile);
    if let Some(vendor) = profile.parent() {
        let _ = disk.remove_dir_blocking(&vendor);
    }
    problems
}

// Remove a file, or a folder and everything below it. A link is removed
// itself, never what it points at.
fn remove_entry(disk: &Disk, at: &Location) -> store::Result<()> {
    if disk.stat_entry_blocking(at)?.is_folder() {
        disk.remove_dir_all_blocking(at)
    } else {
        // Windows removes a link to a folder as a folder.
        disk.remove_file_blocking(at)
            .or_else(|_| disk.remove_dir_blocking(at))
    }
}

// Build the command that starts the supervised server.
//
// Separate from `start` so a test can read the environment back: the
// supervision marker is what tells the server it may hand a bundle upgrade to
// the wrapper, so losing it would silently make in-app upgrades ineligible
// rather than fail loudly. The secret goes over standard input; see
// `desktop_proof`.
fn build_server_command(
    server_executable: &Path,
    profile_dir: &Path,
    log_file: &Path,
    port: u16,
    secret: &ProofSecret,
) -> Result<Command, ProofFault> {
    let mut command = Command::new(server_executable);
    command
        .arg("--config")
        .arg(profile_dir)
        .arg("--log-file")
        .arg(log_file)
        .args(["serve", "--port", &port.to_string()])
        .env(
            weaver_server_core::application_upgrade::WEAVER_PRODUCT.tray_supervised_env,
            "1",
        )
        .stderr(Stdio::piped());
    secret.hand_to(&mut command)?;
    Ok(command)
}

// Keep the server out of the user's face. On Windows a console subsystem
// child would flash a window on every start; on macOS the child inherits the
// wrapper's already-windowless session and needs nothing.
#[cfg(windows)]
fn configure_server_command(command: &mut Command) {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

    command.creation_flags(CREATE_NO_WINDOW);
    // A tray relaunched by the upgrade helper inherits its ignore-Ctrl+C flag;
    // clear it so the server does not inherit it and ignore its stop request.
    // SAFETY: A null handler with FALSE only clears this process's flag.
    unsafe { windows_sys::Win32::System::Console::SetConsoleCtrlHandler(None, 0) };
}

#[cfg(not(windows))]
fn configure_server_command(_command: &mut Command) {}

// Ask the server to shut down cleanly, and report whether it did.
//
// The server writes a database on every job; killing it outright is safe but
// throws away the flush it would otherwise do, so the signal comes first and
// the caller only escalates when this returns false.
#[cfg(any(unix, windows))]
fn request_graceful_stop(child: &mut Child, wait: Duration) -> Result<bool, TrayError> {
    if !send_stop_request(child) {
        return Ok(false);
    }

    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(true),
            Ok(None) => {}
            Err(error) => return Err(TrayError::os(OsStep::CheckServer, error)),
        }
        thread::sleep(Duration::from_millis(100));
    }
    Ok(false)
}

// Ask the server to exit, and report whether the request was delivered.
#[cfg(unix)]
fn send_stop_request(child: &Child) -> bool {
    // SAFETY: `child` is a live process this wrapper started, so its PID is
    // still ours to signal and cannot have been recycled.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    true
}

// The server has a console of its own, windowless, and answers Ctrl+C on it
// with its graceful teardown.
#[cfg(windows)]
fn send_stop_request(child: &Child) -> bool {
    application_updater::windows_process::request_console_interrupt(child.id())
}

// The port in a `GetExtendedTcpTable` row. The table stores it in network
// byte order in the low 16 bits of a `u32`, which Windows, always
// little-endian, reads back byte-swapped.
pub(crate) fn tcp_table_port(raw: u32) -> u16 {
    ((raw & 0xFFFF) as u16).swap_bytes()
}

// A single-page HTTP server used only by `--webview-smoke`.
//
// The smoke test has to prove the webview stack renders a real network
// document, and it has to do that on a machine where no Weaver server is
// installed or running — so it serves its own.
pub(crate) fn start_smoke_server() -> Result<u16, TrayError> {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .map_err(|error| TrayError::os(OsStep::BindSmokeServer, error))?;
    let port = listener
        .local_addr()
        .map_err(|error| TrayError::os(OsStep::ReadSmokePort, error))?
        .port();

    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
            // The request is drained rather than parsed: every request gets the
            // same document, and the only thing that matters is that the socket
            // is not closed before the client finished writing.
            let mut request = [0u8; 1024];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(SMOKE_RESPONSE.as_bytes());
            let _ = stream.flush();
        }
    });

    Ok(port)
}

const SMOKE_BODY: &str = "<!doctype html><title>Weaver webview smoke</title><p>ok</p>";

// Written verbatim, including the length, so the smoke server needs no HTTP
// implementation at all.
const SMOKE_RESPONSE: &str = concat!(
    "HTTP/1.1 200 OK\r\n",
    "Content-Type: text/html; charset=utf-8\r\n",
    "Content-Length: 59\r\n",
    "Connection: close\r\n",
    "\r\n",
    "<!doctype html><title>Weaver webview smoke</title><p>ok</p>",
);

// How long the smoke test waits for the webview to report a result before it
// declares the wiring broken. Generous, because a cold WebView2 or WebKit
// process launch on a loaded CI machine is slow.
pub(crate) const SMOKE_TIMEOUT: Duration = Duration::from_secs(90);

// The line CI greps for. Printed to stdout only on success.
pub(crate) const SMOKE_SUCCESS_LINE: &str = "webview-smoke: ok";

#[cfg(test)]
mod tests {
    use std::io::{BufRead, Write};
    use std::path::Path;

    use super::{
        PopoverContent, PortGate, PortHolder, PortUse, QueueRow, SMOKE_BODY, SMOKE_RESPONSE,
        ServerSupervisor, app_origin, app_url, build_server_command, decode_chunked,
        desktop_profile_dir_from, fetch_popover_content, format_bytes, format_speed, http_origin,
        is_http_url, last_logged_error, logged_error_message, note_version_change,
        opens_in_external_browser, parse_http_response, parse_setup_code_line,
        popover_content_from_graphql, remove_desktop_profile, row_detail, set_cookie_value,
        tcp_table_port,
    };
    #[cfg(unix)]
    use super::{SupervisedServer, TrayError};
    use crate::desktop_proof::{PROOF_PATH, ProofNonce, ProofSecret};

    // The Windows installer cannot read the constant, so its own wait for the
    // old processes is held to it here.
    #[cfg(any(unix, windows))]
    #[test]
    fn a_wrapper_line_is_stamped_in_milliseconds_with_its_offset() {
        let at = jiff::Timestamp::new(1_767_323_045, 678_900_000).unwrap();
        for (hours, expected) in [
            (0, "2026-01-02T03:04:05.678Z"),
            (-7, "2026-01-01T20:04:05.678-07:00"),
        ] {
            let now = at.to_zoned_datetime(jiff::tz::offset(hours).to_time_zone());
            assert_eq!(super::wrapper_stamp(&now), expected);
        }
    }

    #[test]
    fn the_installer_waits_as_long_as_the_tray_before_it_kills() {
        let installer = include_str!("../../../../../packaging/windows/weaver.wxs");
        let wait = format!(
            "Wait-Process -Timeout {} ",
            super::GRACEFUL_STOP_TIMEOUT.as_secs()
        );
        assert_eq!(super::GRACEFUL_STOP_TIMEOUT.as_secs(), 60);
        assert_eq!(installer.matches("Wait-Process -Timeout ").count(), 1);
        assert_eq!(installer.matches(wait.as_str()).count(), 1);
        let waits_at = installer.find(wait.as_str()).expect("the installer waits");
        let kills_at = installer
            .find("Stop-Process -Force")
            .expect("the installer kills");
        assert!(waits_at < kills_at, "the wait comes before the kill");
    }

    #[test]
    fn a_tcp_table_port_is_read_out_of_network_byte_order() {
        // 9090 is 0x2382; the table holds the bytes 0x23 0x82, which a
        // little-endian `u32` read gives back as 0x8223.
        assert_eq!(tcp_table_port(0x0000_8223), 9090);
        // Only the low 16 bits carry the port.
        assert_eq!(tcp_table_port(0xFFFF_8223), 9090);
        assert_eq!(tcp_table_port(0x0000_5000), 80);
    }

    #[test]
    fn the_spawn_command_marks_the_server_as_tray_supervised() {
        let secret = ProofSecret::generate().unwrap();
        let command = build_server_command(
            Path::new("/opt/weaver/weaver"),
            Path::new("/opt/weaver/profile"),
            Path::new("/opt/weaver/profile/logs/weaver.log"),
            8080,
            &secret,
        )
        .unwrap();
        crate::desktop_proof::tests::assert_kept_out(&secret, &command);
        let marker = weaver_server_core::application_upgrade::WEAVER_PRODUCT.tray_supervised_env;
        let supervised = command
            .get_envs()
            .find(|(key, _)| *key == std::ffi::OsStr::new(marker))
            .and_then(|(_, value)| value);
        assert_eq!(
            supervised,
            Some(std::ffi::OsStr::new("1")),
            "the supervised server must see {marker}=1, or bundle upgrades are never eligible"
        );
    }

    #[test]
    fn setup_code_parser_accepts_only_the_exact_marker() {
        use weaver_server_core::auth::SETUP_CODE_MARKER;
        let code = "K7PM-2XQR";
        assert_eq!(
            parse_setup_code_line(&format!("#   {SETUP_CODE_MARKER}{code}   #")),
            Some(code.to_string())
        );
        assert_eq!(
            parse_setup_code_line(&format!("{SETUP_CODE_MARKER}short")),
            None
        );
        assert_eq!(parse_setup_code_line("unrelated setup code"), None);
    }

    #[test]
    fn stderr_forwarding_filters_secrets_across_child_restarts() {
        use super::{LogDelivery, forward_server_stderr};
        use std::sync::{Arc, Mutex};
        use weaver_server_core::auth::SETUP_CODE_MARKER;
        let (sent, received) = std::sync::mpsc::channel();
        let (writer, guard) = LogDelivery::new("stderr-fixture", move |bytes| {
            sent.send(bytes.to_vec()).unwrap();
            Ok(())
        })
        .unwrap();
        let setup = Arc::new(Mutex::new(None));
        for child in 0..2 {
            let input = format!("{SETUP_CODE_MARKER}K7PM-2XQR\nchild {child}\n");
            forward_server_stderr(input.as_bytes(), setup.clone(), Some(writer.clone()));
            assert_eq!(
                received.recv().unwrap(),
                format!("child {child}\n").as_bytes()
            );
            assert_eq!(setup.lock().unwrap().as_deref(), Some("K7PM-2XQR"));
        }
        drop(guard);
        assert!(received.recv().is_err());
    }

    #[test]
    fn desktop_profile_is_isolated_from_legacy_portable_state() {
        let local_app_data = Path::new(r"C:\\")
            .join("Users")
            .join("example")
            .join("AppData")
            .join("Local");

        assert_eq!(
            desktop_profile_dir_from(&local_app_data),
            local_app_data.join("ScryerMedia").join("Weaver")
        );
    }

    const EARLIER_RUN: &str =
        "2026-09-11T09:00:00.000-04:00 ERROR weaver: an earlier run's failure\n";

    #[test]
    fn a_failed_start_reports_the_error_it_logged() {
        let dir = tempfile::tempdir().unwrap();
        let log_file = dir.path().join("weaver.log");
        let this_run = concat!(
            "2026-09-11T10:00:00.000-04:00  INFO weaver: opening database\n",
            r"2026-09-11T10:00:00.100-04:00 ERROR weaver: failed to open database (C:\Weaver\weaver.db): database is locked",
            "\n",
            "2026-09-11T10:00:00.200-04:00  INFO weaver: shutting down\n",
        );
        std::fs::write(&log_file, EARLIER_RUN).unwrap();
        let checkpoint = weaver_server_core::runtime::log_file::LogCheckpoint::capture(&log_file);
        std::fs::write(&log_file, format!("{EARLIER_RUN}{this_run}")).unwrap();

        assert_eq!(
            last_logged_error(&log_file, &checkpoint).as_deref(),
            Some(r"failed to open database (C:\Weaver\weaver.db): database is locked")
        );
    }

    #[test]
    fn a_failed_start_that_logged_no_error_is_not_blamed_on_an_earlier_run() {
        let dir = tempfile::tempdir().unwrap();
        let log_file = dir.path().join("weaver.log");
        let this_run = "2026-09-11T10:00:00.000-04:00  INFO weaver: opening database\n";
        std::fs::write(&log_file, EARLIER_RUN).unwrap();
        let checkpoint = weaver_server_core::runtime::log_file::LogCheckpoint::capture(&log_file);
        std::fs::write(&log_file, format!("{EARLIER_RUN}{this_run}")).unwrap();

        assert_eq!(last_logged_error(&log_file, &checkpoint), None);
    }

    #[test]
    fn a_log_rotated_by_the_failed_start_is_read_from_its_beginning() {
        use std::io::Write;
        use weaver_server_core::runtime::log_file::{LogCheckpoint, LogFilePolicy, open_log_file};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("weaver.log");
        std::fs::write(&path, EARLIER_RUN).unwrap();
        let checkpoint = LogCheckpoint::capture(&path);
        let (writer, guard) = open_log_file(
            &path,
            LogFilePolicy {
                max_bytes: 1,
                max_files: 5,
            },
        )
        .unwrap();
        writer
            .make_writer()
            .write_all(b"2026-09-11T10:00:00.000-04:00 ERROR weaver: the port is in use\n")
            .unwrap();
        // Force the next rollover even if compression is still pending.
        writer.make_writer().write_all(&vec![b' '; 1024]).unwrap();
        writer
            .make_writer()
            .write_all(b"2026-09-11T10:00:00.100-04:00 INFO weaver: stopped\n")
            .unwrap();
        drop(guard);
        assert_eq!(
            last_logged_error(&path, &checkpoint).as_deref(),
            Some("the port is in use")
        );
    }

    #[test]
    fn only_error_lines_carry_a_start_failure() {
        assert_eq!(
            logged_error_message("2026-09-11T10:00:00.000-04:00  WARN weaver: slow disk"),
            None
        );
        assert_eq!(
            logged_error_message(
                "2026-09-11T10:00:00.000-04:00  INFO weaver: the server said ERROR and went on"
            ),
            None
        );
        assert_eq!(
            logged_error_message(
                r"2026-09-11T10:00:00.000-04:00 ERROR weaver::bootstrap: cannot create data_dir directory (D:\Weaver): access is denied"
            )
            .as_deref(),
            Some(r"cannot create data_dir directory (D:\Weaver): access is denied")
        );
    }

    #[test]
    fn uninstall_keeps_download_folders_that_hold_files() {
        let root = tempfile::tempdir().unwrap();
        let profile = desktop_profile_dir_from(root.path());
        let download = profile
            .join("complete")
            .join("Example Title")
            .join("example.mkv");
        std::fs::create_dir_all(download.parent().unwrap()).unwrap();
        std::fs::write(&download, b"media").unwrap();
        std::fs::create_dir_all(profile.join("logs")).unwrap();
        std::fs::create_dir_all(profile.join("WebView2").join("EBWebView")).unwrap();
        std::fs::create_dir_all(profile.join("intermediate")).unwrap();
        for file in [
            "weaver.db",
            "weaver.db-wal",
            "weaver.db-shm",
            "encryption.key",
        ] {
            std::fs::write(profile.join(file), b"state").unwrap();
        }
        std::fs::write(profile.join("logs").join("weaver.log"), b"log").unwrap();

        assert!(remove_desktop_profile(&profile).is_empty());

        assert!(download.is_file());
        let left = std::fs::read_dir(&profile)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert_eq!(left, vec!["complete".to_string()]);
    }

    #[test]
    fn uninstall_removes_an_emptied_profile_and_its_vendor_folder() {
        let root = tempfile::tempdir().unwrap();
        let profile = desktop_profile_dir_from(root.path());
        std::fs::create_dir_all(profile.join("complete")).unwrap();
        std::fs::write(profile.join("weaver.db"), b"state").unwrap();

        assert!(remove_desktop_profile(&profile).is_empty());

        assert!(!root.path().join("ScryerMedia").exists());
        assert!(root.path().is_dir());
    }

    #[test]
    fn a_version_change_is_reported_once_per_upgrade() {
        let profile = tempfile::tempdir().unwrap();
        // A first run has nothing earlier to differ from.
        assert!(!note_version_change(profile.path(), "1.0.0"));
        assert!(!note_version_change(profile.path(), "1.0.0"));
        assert!(note_version_change(profile.path(), "1.1.0"));
        assert!(!note_version_change(profile.path(), "1.1.0"));
    }

    #[test]
    fn a_profile_from_before_the_marker_counts_as_upgraded() {
        let profile = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(profile.path().join("logs")).unwrap();
        std::fs::write(profile.path().join("logs").join("weaver.log"), b"log").unwrap();
        assert!(note_version_change(profile.path(), "1.1.0"));
        assert!(!note_version_change(profile.path(), "1.1.0"));
    }

    #[test]
    fn a_marker_that_cannot_be_written_reports_no_change() {
        let profile = tempfile::tempdir().unwrap();
        let missing = profile.path().join("absent");
        assert!(!note_version_change(&missing, "1.1.0"));
    }

    #[test]
    fn uninstall_without_a_profile_has_nothing_to_do() {
        let root = tempfile::tempdir().unwrap();
        assert!(remove_desktop_profile(&desktop_profile_dir_from(root.path())).is_empty());
    }

    #[test]
    fn the_app_window_stays_on_the_local_server() {
        let origin = app_origin(9090);
        assert_eq!(origin, "http://127.0.0.1:9090");
        assert_eq!(app_url(9090), "http://127.0.0.1:9090/");

        for inside in [
            "http://127.0.0.1:9090",
            "http://127.0.0.1:9090/",
            "http://127.0.0.1:9090/queue",
            "http://127.0.0.1:9090/graphql?query=1",
            "http://127.0.0.1:9090/#/settings",
            "HTTP://127.0.0.1:9090/queue",
        ] {
            assert!(
                !opens_in_external_browser(&origin, inside),
                "{inside} should stay in the app window"
            );
        }
    }

    #[test]
    fn links_off_the_local_server_go_to_the_browser() {
        let origin = app_origin(9090);

        for outside in [
            "https://example.invalid/docs",
            // Same host and port, different scheme: not the app.
            "https://127.0.0.1:9090/",
            // Same host, different port: somebody else's server.
            "http://127.0.0.1:9091/",
            // A host alias is still a different origin, and the app never
            // links to itself that way.
            "http://localhost:9090/",
            // Userinfo cannot be used to smuggle the origin check.
            "http://127.0.0.1:9090@example.invalid/",
        ] {
            assert!(
                opens_in_external_browser(&origin, outside),
                "{outside} should open in the browser"
            );
        }
    }

    #[test]
    fn non_http_documents_are_left_to_the_webview() {
        let origin = app_origin(9090);

        for internal in [
            "about:blank",
            "data:text/html,<p>hi</p>",
            "blob:http://127.0.0.1:9090/9d1f",
            "javascript:void(0)",
            "",
        ] {
            assert!(
                !opens_in_external_browser(&origin, internal),
                "{internal} should be left to the webview"
            );
            assert_eq!(http_origin(internal), None);
        }
    }

    #[test]
    fn only_http_links_are_opened_for_a_page() {
        for opened in [
            "http://example.invalid/item",
            "https://example.invalid/item?id=1#top",
            "HTTPS://Example.Invalid/",
            "hTtP://127.0.0.1:9090",
        ] {
            assert!(is_http_url(opened), "{opened} should open");
        }
        for dropped in [
            "file:///etc/passwd",
            "file://server/share/run.exe",
            "ms-settings:privacy",
            "steam://run/1",
            "x-custom://payload",
            "javascript:alert(1)",
            "mailto:someone@example.invalid",
            "data:text/html,<p>hi</p>",
            "",
            "http",
            "http:",
            "http:/example.invalid",
            "http://",
            "https:///path",
            "httpx://example.invalid/",
            " https://example.invalid/",
        ] {
            assert!(!is_http_url(dropped), "{dropped:?} should be dropped");
        }
    }

    #[test]
    fn the_smoke_response_declares_its_own_length() {
        let (headers, body) = SMOKE_RESPONSE
            .split_once("\r\n\r\n")
            .expect("smoke response has a header block");
        assert_eq!(body, SMOKE_BODY);
        assert!(
            headers.contains(&format!("Content-Length: {}", SMOKE_BODY.len())),
            "declared length must match the body: {headers}"
        );
    }

    // -- who is on the port --------------------------------------------------

    // A listener on a port of its own that answers every request with what
    // `answer` makes of its first line, one after another until the test ends.
    fn listener(answer: impl Fn(&str) -> (u16, Vec<u8>) + Send + 'static) -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut lines = std::io::BufReader::new(stream.try_clone().unwrap()).lines();
                let Some(Ok(first)) = lines.next() else {
                    continue;
                };
                while lines
                    .next()
                    .is_some_and(|line| line.is_ok_and(|line| !line.is_empty()))
                {}
                let (status, body) = answer(&first);
                let head = format!(
                    "HTTP/1.1 {status} x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&[head.as_bytes(), &body].concat());
            }
        });
        port
    }

    // The nonce a request line asks about, if it asks for a proof.
    fn nonce_of(first_line: &str) -> Option<ProofNonce> {
        let target = first_line.split(' ').nth(1)?;
        let (path, query) = target.split_once('?')?;
        (path == PROOF_PATH)
            .then(|| ProofNonce::from_query(query))
            .flatten()
    }

    // A server that holds `secret` and answers `/` with `root`.
    fn prover(secret: ProofSecret, root: u16) -> u16 {
        listener(move |line| match nonce_of(line) {
            Some(nonce) => (200, secret.prove(&nonce).as_ref().to_vec()),
            None => (root, WEAVER_PAGE.to_vec()),
        })
    }

    // No probe in a test gives up before the listener has answered it.
    const PATIENT: std::time::Duration = std::time::Duration::from_secs(3600);

    const WEAVER_PAGE: &[u8] = b"<!doctype html><title>Weaver</title>";

    fn gate(port: u16, secret: Option<&ProofSecret>) -> PortGate {
        let gate = PortGate {
            patience: PATIENT,
            ..PortGate::new(port)
        };
        gate.state().secret = secret.cloned();
        gate
    }

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("free port")
            .port()
    }

    #[test]
    fn only_the_server_that_holds_this_starts_secret_is_ours() {
        let secret = ProofSecret::generate().unwrap();
        let port = prover(secret.clone(), 200);
        let ours = gate(port, Some(&secret));
        assert_eq!(ours.holder(), PortHolder::Ours);
        assert!(ours.ready());
        assert!(!ours.refuses());

        // The same server to an app that did not start it, and a server that
        // was started by another app.
        assert_eq!(gate(port, None).holder(), PortHolder::Foreign);
        let another = ProofSecret::generate().unwrap();
        assert_eq!(gate(port, Some(&another)).holder(), PortHolder::Foreign);
    }

    #[test]
    fn our_server_is_not_ready_before_its_page_is() {
        let secret = ProofSecret::generate().unwrap();
        let gate = gate(prover(secret.clone(), 503), Some(&secret));
        assert_eq!(gate.holder(), PortHolder::Ours);
        assert!(!gate.ready());
    }

    #[test]
    fn a_page_titled_weaver_proves_nothing() {
        let secret = ProofSecret::generate().unwrap();
        let gate = gate(listener(|_| (200, WEAVER_PAGE.to_vec())), Some(&secret));
        assert_eq!(gate.holder(), PortHolder::Foreign);
        assert!(gate.refuses());
        assert!(!gate.ready());
    }

    #[test]
    fn an_answer_to_an_earlier_nonce_proves_nothing() {
        let secret = ProofSecret::generate().unwrap();
        let earlier = ProofNonce::generate().unwrap();
        let replayed = secret.prove(&earlier).as_ref().to_vec();
        let port = listener(move |_| (200, replayed.clone()));
        assert_eq!(gate(port, Some(&secret)).holder(), PortHolder::Foreign);
    }

    #[test]
    fn opening_a_foreign_listener_holds_until_the_port_is_free() {
        let foreign = gate(listener(|_| (200, WEAVER_PAGE.to_vec())), None);
        foreign.open_foreign();
        assert_eq!(foreign.holder(), PortHolder::Foreign);
        assert!(!foreign.refuses());
        assert!(foreign.ready());

        let free = gate(free_port(), None);
        free.open_foreign();
        assert_eq!(free.holder(), PortHolder::Free);
        assert!(!free.ready());
        assert!(!free.state().opened);
    }

    // The session the popover keeps goes to nobody the user did not choose.
    #[test]
    fn the_popover_sends_a_foreign_listener_no_session() {
        let (seen, requests) = std::sync::mpsc::channel();
        let port = listener(move |line| {
            seen.send(nonce_of(line).is_some()).unwrap();
            (200, WEAVER_PAGE.to_vec())
        });
        let mut cookie = Some("session".to_string());
        let content = fetch_popover_content(&gate(port, None), &mut cookie);
        assert_eq!(content, PopoverContent::Unavailable);
        assert_eq!(cookie, None);
        assert_eq!(requests.try_iter().collect::<Vec<_>>(), [true]);
    }

    #[test]
    fn starting_over_a_foreign_weaver_asks_first_and_starts_nothing() {
        let profile = tempfile::tempdir().expect("tempdir");
        let port = listener(|_| (200, WEAVER_PAGE.to_vec()));
        let mut supervisor = ServerSupervisor::new(profile.path().to_path_buf(), port);
        supervisor.gate.patience = PATIENT;
        assert_eq!(supervisor.start().unwrap(), PortUse::AskFirst);
        assert_eq!(supervisor.restart().unwrap(), PortUse::AskFirst);
        assert!(supervisor.server.is_none());

        supervisor.gate().open_foreign();
        assert_eq!(supervisor.start().unwrap(), PortUse::Allowed);
        assert_eq!(supervisor.wait_until_ready().unwrap(), PortUse::Allowed);
        assert!(supervisor.server.is_none());
    }

    // -- the queue snapshot the popover shows --------------------------------

    fn snapshot(items: &str, is_paused: bool) -> String {
        format!(
            "{{\"data\":{{\"queueSnapshot\":{{\"items\":[{items}],\
             \"globalState\":{{\"isPaused\":{is_paused}}}}}}}}}"
        )
    }

    fn item(title: &str, state: &str, percent: f64, rates: &str) -> String {
        format!(
            "{{\"id\":1,\"displayTitle\":\"{title}\",\"name\":\"{title}.nzb\",\
             \"state\":\"{state}\",\"progressPercent\":{percent},\
             \"phaseProgress\":[{rates}]}}"
        )
    }

    fn phase(phase: &str, rate: &str) -> String {
        format!("{{\"phase\":\"{phase}\",\"rateBps\":{rate}}}")
    }

    #[test]
    fn a_declared_length_response_splits_into_status_headers_and_body() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                    Content-Length: 2\r\n\r\n{}";
        let response = parse_http_response(raw).expect("a well-formed response parses");

        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"{}");
        assert_eq!(
            response
                .headers
                .iter()
                .find(|(field, _)| field == "Content-Type")
                .map(|(_, value)| value.as_str()),
            Some("application/json")
        );
    }

    #[test]
    fn a_chunked_response_is_reassembled() {
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
                    5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\n\r\n";
        let response = parse_http_response(raw).expect("a chunked response parses");

        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"hello world");
    }

    #[test]
    fn a_truncated_chunked_body_is_rejected_rather_than_guessed() {
        assert_eq!(decode_chunked(b"5\r\nhel"), None);
        assert_eq!(decode_chunked(b"zz\r\n"), None);
        // No terminating zero chunk: the response never finished arriving.
        assert_eq!(decode_chunked(b"5\r\nhello\r\n"), None);
    }

    #[test]
    fn a_response_without_a_header_block_is_not_a_response() {
        assert_eq!(parse_http_response(b"HTTP/1.1 200 OK\r\n"), None);
        assert_eq!(parse_http_response(b""), None);
    }

    #[test]
    fn the_session_cookie_is_read_out_of_its_own_set_cookie_header() {
        let headers = vec![
            ("Set-Cookie".to_string(), "other=nope; Path=/".to_string()),
            (
                "set-cookie".to_string(),
                "weaver_session=abc123; Path=/; HttpOnly; SameSite=Strict".to_string(),
            ),
        ];
        assert_eq!(
            set_cookie_value(&headers, "weaver_session"),
            Some("abc123".to_string())
        );
        assert_eq!(set_cookie_value(&headers, "weaver_jwt"), None);
    }

    #[test]
    fn a_cleared_cookie_is_not_a_session() {
        let headers = vec![(
            "Set-Cookie".to_string(),
            "weaver_session=; Path=/; Max-Age=0".to_string(),
        )];
        assert_eq!(set_cookie_value(&headers, "weaver_session"), None);
    }

    #[test]
    fn a_downloading_queue_reports_the_summed_rate() {
        let items = [
            item(
                "Silver Horizon",
                "DOWNLOADING",
                42.5,
                &format!("{},{}", phase("DOWNLOAD", "1048576"), phase("PAR2", "null")),
            ),
            item(
                "Amber Tide",
                "FETCHING_REPAIR_DATA",
                90.0,
                &phase("DOWNLOAD", "1048576"),
            ),
            // Not downloading: its rate must not be counted.
            item(
                "Copper Lane",
                "EXTRACTING",
                10.0,
                &phase("EXTRACT", "999999"),
            ),
        ]
        .join(",");
        let content =
            popover_content_from_graphql(&snapshot(&items, false)).expect("a snapshot maps");

        assert_eq!(content.status(), Some("Downloading — 2.0 MB/s"));
        assert_eq!(content.message(), None);
        assert_eq!(content.rows().len(), 3);
        assert_eq!(content.rows()[0].name, "Silver Horizon");
        assert_eq!(content.rows()[0].state, "Downloading");
        assert_eq!(content.rows()[1].state, "Fetching repair data");
    }

    #[test]
    fn a_paused_queue_says_so_whatever_its_items_are_doing() {
        let items = item(
            "Silver Horizon",
            "DOWNLOADING",
            1.0,
            &phase("DOWNLOAD", "5000"),
        );
        let content =
            popover_content_from_graphql(&snapshot(&items, true)).expect("a snapshot maps");

        assert_eq!(content.status(), Some("Paused"));
    }

    #[test]
    fn a_queue_with_nothing_moving_is_queued_and_an_empty_one_is_idle() {
        let waiting = item("Silver Horizon", "QUEUED", 0.0, "");
        let content =
            popover_content_from_graphql(&snapshot(&waiting, false)).expect("a snapshot maps");
        assert_eq!(content.status(), Some("Queued"));
        assert_eq!(content.message(), None);

        let content = popover_content_from_graphql(&snapshot("", false)).expect("a snapshot maps");
        assert_eq!(content.status(), Some("Idle"));
        assert_eq!(content.message(), Some("Queue is empty"));
        assert!(content.rows().is_empty());
    }

    #[test]
    fn the_popover_shows_at_most_five_rows() {
        let items = (0..9)
            .map(|index| item(&format!("Item {index}"), "QUEUED", 0.0, ""))
            .collect::<Vec<_>>()
            .join(",");
        let content =
            popover_content_from_graphql(&snapshot(&items, false)).expect("a snapshot maps");

        assert_eq!(content.rows().len(), 5);
        assert_eq!(content.rows()[0].name, "Item 0");
        assert_eq!(content.rows()[4].name, "Item 4");
    }

    #[test]
    fn an_unknown_state_still_produces_a_row() {
        let items = item("Silver Horizon", "TELEPORTING", 55.4, "");
        let content =
            popover_content_from_graphql(&snapshot(&items, false)).expect("a snapshot maps");

        assert_eq!(content.rows().len(), 1);
        assert_eq!(content.rows()[0].state, "Teleporting");
        // Unknown states are not downloading states, so no speed is claimed.
        assert_eq!(content.status(), Some("Queued"));
    }

    #[test]
    fn an_out_of_range_progress_is_pulled_back_onto_the_bar() {
        let items = [
            item("Over", "QUEUED", 140.0, ""),
            item("Under", "QUEUED", -3.0, ""),
        ]
        .join(",");
        let content =
            popover_content_from_graphql(&snapshot(&items, false)).expect("a snapshot maps");

        assert_eq!(content.rows()[0].progress_percent, 100.0);
        assert_eq!(content.rows()[1].progress_percent, 0.0);
    }

    #[test]
    fn an_item_without_a_display_title_falls_back_to_its_name() {
        let items = "{\"id\":1,\"displayTitle\":\"  \",\"name\":\"amber-tide.nzb\",\
                     \"state\":\"QUEUED\",\"progressPercent\":0,\"phaseProgress\":[]}";
        let content =
            popover_content_from_graphql(&snapshot(items, false)).expect("a snapshot maps");

        assert_eq!(content.rows()[0].name, "amber-tide.nzb");
    }

    #[test]
    fn a_server_that_answers_with_something_else_is_running_but_unavailable() {
        // The offline message is reserved for a port nobody answered; anything
        // that replied is running, whatever it replied with.
        assert_ne!(PopoverContent::Unavailable, PopoverContent::Offline);
    }

    #[test]
    fn a_body_that_is_not_a_queue_snapshot_maps_to_nothing() {
        for body in [
            "{}",
            "not json",
            "{\"errors\":[{\"message\":\"unauthorized\"}]}",
            "{\"data\":{}}",
        ] {
            assert_eq!(popover_content_from_graphql(body), None, "{body}");
        }
    }

    #[test]
    fn the_offline_and_refused_states_carry_no_status_line() {
        let offline = PopoverContent::Offline;
        assert_eq!(offline.status(), None);
        assert_eq!(offline.message(), Some("Weaver isn't running"));
        assert!(offline.rows().is_empty());

        let refused = PopoverContent::Unavailable;
        assert_eq!(refused.status(), None);
        assert_eq!(refused.message(), Some("Queue unavailable — open Weaver"));
    }

    #[test]
    fn byte_scales_match_the_web_ui() {
        assert_eq!(format_bytes(0.0), "0 B");
        assert_eq!(format_bytes(-1.0), "0 B");
        assert_eq!(format_bytes(f64::NAN), "0 B");
        assert_eq!(format_bytes(512.0), "512 B");
        assert_eq!(format_bytes(1024.0), "1.0 KB");
        assert_eq!(format_bytes(1024.0 * 1024.0 * 1.5), "1.5 MB");
        assert_eq!(format_bytes(1024f64.powi(4) * 3.0), "3.0 TB");
        // Past the last unit the scale stops rather than running off the table.
        assert_eq!(format_bytes(1024f64.powi(5)), "1024.0 TB");
        assert_eq!(format_speed(1024.0), "1.0 KB/s");
    }

    #[test]
    fn a_row_detail_reads_state_then_percent() {
        let row = QueueRow {
            name: "Silver Horizon".to_string(),
            state: "Downloading".to_string(),
            progress_percent: 42.5,
        };
        assert_eq!(row_detail(&row), "Downloading · 43%");
    }

    // -- the server's relaunch request ---------------------------------------

    // The request is a specific exit code and nothing else. An ordinary
    // failure, a panic, a clean exit and a signal must all stay ordinary
    // exits, or a crashing server would relaunch the app in a loop.
    #[cfg(unix)]
    #[test]
    fn only_the_relaunch_exit_code_asks_the_wrapper_to_relaunch() {
        use std::os::unix::process::ExitStatusExt;

        use crate::bundle_relaunch::{BUNDLE_RELAUNCH_EXIT_CODE, is_bundle_relaunch_exit};

        let exited = |code: i32| std::process::ExitStatus::from_raw(code << 8);
        assert!(is_bundle_relaunch_exit(exited(BUNDLE_RELAUNCH_EXIT_CODE)));
        for code in [0, 1, 2, 70, 86, 88, 101, 255] {
            assert!(
                !is_bundle_relaunch_exit(exited(code)),
                "exit code {code} must not be read as a relaunch request"
            );
        }
        // Killed by signal 87: no exit code at all.
        assert!(!is_bundle_relaunch_exit(
            std::process::ExitStatus::from_raw(BUNDLE_RELAUNCH_EXIT_CODE)
        ));
    }

    // Opening the window after the upgraded server exited, but before the
    // supervision poll ran, reaps the relaunch exit in `start`. The relaunch
    // must survive that: `start` refuses to launch a server under the stale
    // wrapper, and the next poll still reports the relaunch, once.
    #[cfg(unix)]
    #[test]
    fn a_relaunch_exit_reaped_by_start_still_reaches_the_poll() {
        let profile = tempfile::tempdir().expect("tempdir");
        let port = free_port();
        let mut supervisor = ServerSupervisor::new(profile.path().to_path_buf(), port);
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exit 87"])
            .spawn()
            .expect("spawn a child that exits with the relaunch code");
        // Settle the exit now; `try_wait` then returns the recorded status.
        child.wait().expect("child exits");
        supervisor.server = Some(child);

        let started = supervisor.start();
        assert!(
            matches!(started, Err(TrayError::RelaunchPending)),
            "{started:?}"
        );
        assert!(
            supervisor.server.is_none(),
            "no server under the stale wrapper"
        );

        assert_eq!(
            supervisor.poll_supervised_server().unwrap(),
            SupervisedServer::RelaunchRequested
        );
        assert_eq!(
            supervisor.poll_supervised_server().unwrap(),
            SupervisedServer::Running,
            "the relaunch is reported once"
        );
    }
}
