// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The channel between the server and the Android app that runs it as a
// child process. The server writes lines of `WEAVER_ANDROID ` and one JSON
// object to stdout; every other stdout line is log text. The app writes one
// JSON object per line to stdin; an unknown type or a malformed line is
// ignored, and stdin's end means the app is gone, which stops the server as
// SIGTERM does.
//
// The iOS app runs the server inside itself, as iOS starts no child process.
// The messages are the same both ways; the JSON objects pass through calls
// (see `ios_host`) in place of the pipes.
//
// The protocol, the bounded line reader and the activity gate are plain
// code built and tested everywhere; only the wiring runs on Android and iOS.

#![cfg_attr(not(target_os = "android"), allow(dead_code))]

use std::collections::VecDeque;
use std::io::{self, BufRead};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use weaver_server_core::auth::{RandomSource, hash_api_key};
#[cfg(test)]
use weaver_server_core::jobs::job_failure::JobFailure;
#[cfg(test)]
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::jobs::{JobStatus, Protocol};
use weaver_server_core::security::{DeviceSession, RuntimeSecurityConfig};

#[cfg(unix)]
mod instance_lock;

// What starts every line the server writes for the app.
pub(crate) const PREFIX: &str = "WEAVER_ANDROID ";

// The longest line read from the app; a longer one is skipped whole.
const MAX_LINE_BYTES: usize = 64 * 1024;

// The most interfaces, and addresses on each, a network report keeps.
const MAX_INTERFACES: usize = 64;
const MAX_ADDRESSES: usize = 64;

// The longest interface name Linux has (IFNAMSIZ less its NUL).
const MAX_INTERFACE_NAME_BYTES: usize = 15;

// The most lines waiting for a stdout the app is slow to read; past it the
// oldest goes.
const MAX_WAITING_LINES: usize = 256;

// The least time between two activity reports.
const ACTIVITY_INTERVAL: Duration = Duration::from_secs(2);

// How far back history is searched for a job that just finished: it lands
// at the front, so a few entries is plenty.
const HISTORY_LOOKBACK: usize = 64;

// How many finished items are remembered, so none is reported twice.
const ANNOUNCED_HELD: usize = 128;

// The environment variable that carries the last network report across an
// in-place restart.
#[cfg_attr(not(target_os = "android"), allow(dead_code))]
const NETWORK_ENV: &str = "WEAVER_ANDROID_NETWORK";

// The same for the storage volumes the app last reported.
const STORAGE_ENV: &str = "WEAVER_ANDROID_STORAGE";

// Whether the device keeps Weaver to Wi-Fi and is off it. The app sets it
// at each start, so nothing runs before its first line is read.
const OFF_WIFI_ENV: &str = "WEAVER_ANDROID_OFF_WIFI";

// The most volumes a storage report keeps, the longest path of one (Linux's
// PATH_MAX less its NUL), and the longest label.
const MAX_VOLUMES: usize = 32;
const MAX_VOLUME_PATH_BYTES: usize = 4095;
const MAX_VOLUME_LABEL_BYTES: usize = 256;

// ---- Server to app ----

// What the downloads are doing, as the app shows it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Activity {
    pub active: u64,
    pub down_bps: u64,
    pub up_bps: u64,
    pub paused: bool,
}

// How a finished item came out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FinishedStatus {
    Complete,
    Partial,
    Failed,
}

// What to say of a job that ended. A torrent's download was reported when it
// ended; only its failure is new here. One the operator cancelled or removed
// reads as failed in history, and is no news to them.
fn finished_status(protocol: Protocol, status: &JobStatus) -> Option<FinishedStatus> {
    match status {
        JobStatus::Complete if protocol != Protocol::Torrent => Some(FinishedStatus::Complete),
        JobStatus::Partial if protocol != Protocol::Torrent => Some(FinishedStatus::Partial),
        JobStatus::Failed { error } => {
            (!error.code().is_cancel()).then_some(FinishedStatus::Failed)
        }
        _ => None,
    }
}

// Why the server started with no device session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum DeviceSessionFailure {
    // The operating system gave no random bytes for a token.
    RandomUnavailable,
}

// No Debug: it would print the device token and the setup code.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Message<'a> {
    Ready {
        address: String,
    },
    DeviceSession {
        token: &'a str,
    },
    DeviceSessionUnavailable {
        reason: DeviceSessionFailure,
    },
    SetupCode {
        code: &'a str,
    },
    SetupComplete,
    Activity(Activity),
    Finished {
        id: u64,
        name: &'a str,
        status: FinishedStatus,
    },
}

// One message as the line the app reads, newline included. JSON escapes
// every control character, so no field can start a line of its own.
fn line(message: &Message<'_>) -> String {
    let mut line = String::from(PREFIX);
    // Serializing these plain structs to a String cannot fail.
    line.push_str(&serde_json::to_string(message).unwrap_or_default());
    line.push('\n');
    line
}

// The lines waiting for stdout: the ones in order, and the latest activity
// apart from them, so a slow reader gets the newest figures and not a
// backlog of old ones.
#[derive(Default)]
struct Waiting {
    lines: VecDeque<String>,
    activity: Option<String>,
    closed: bool,
}

impl Waiting {
    fn push(&mut self, line: String) {
        if self.lines.len() == MAX_WAITING_LINES {
            self.lines.pop_front();
        }
        self.lines.push_back(line);
    }

    fn is_empty(&self) -> bool {
        self.lines.is_empty() && self.activity.is_none()
    }

    fn take(&mut self) -> Vec<String> {
        let mut taken: Vec<String> = self.lines.drain(..).collect();
        taken.extend(self.activity.take());
        taken
    }
}

// What the server hands its stdout writer. A producer never waits on the
// app: it queues and goes on.
#[derive(Default)]
struct Outbox {
    waiting: Mutex<Waiting>,
    wake: Condvar,
}

impl Outbox {
    fn send(&self, message: &Message<'_>) {
        let line = line(message);
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        if waiting.closed {
            return;
        }
        match message {
            Message::Activity(_) => waiting.activity = Some(line),
            _ => waiting.push(line),
        }
        drop(waiting);
        self.wake.notify_one();
    }

    // Writes what waits to `out`, a whole line per write, until a write
    // fails: the app has closed its end, and what follows is dropped. Ends too
    // once the outbox is closed.
    fn drain_into(&self, mut out: impl FnMut(&[u8]) -> io::Result<()>) {
        loop {
            let lines = {
                let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
                while waiting.is_empty() {
                    if waiting.closed {
                        return;
                    }
                    waiting = self
                        .wake
                        .wait(waiting)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                waiting.take()
            };
            for line in lines {
                if out(line.as_bytes()).is_err() {
                    self.close();
                    return;
                }
            }
        }
    }

    // Drops what waits and everything sent after it, and ends the writer.
    fn close(&self) {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.closed = true;
        waiting.lines.clear();
        waiting.activity = None;
        drop(waiting);
        self.wake.notify_all();
    }
}

const DEVICE_TOKEN_BYTES: usize = 32;

// Opens the device session the app asked for: draws its token, tells the app
// once, and keeps only the token's hash. With no random bytes it stays shut
// and the app is told so.
fn open_device_session_with(
    security: &mut RuntimeSecurityConfig,
    random: &dyn RandomSource,
    outbox: &Outbox,
) {
    match security.device_session {
        DeviceSession::Unavailable => {}
        DeviceSession::Off | DeviceSession::Open { .. } => return,
    }
    let mut bytes = [0u8; DEVICE_TOKEN_BYTES];
    if random.fill(&mut bytes).is_err() {
        tracing::error!("no random bytes for a device session; the app has to sign in");
        outbox.send(&Message::DeviceSessionUnavailable {
            reason: DeviceSessionFailure::RandomUnavailable,
        });
        return;
    }
    let token = crate::http::hash_to_hex(bytes);
    security.device_session = DeviceSession::Open {
        verifier: crate::http::hash_to_hex(hash_api_key(&token)),
    };
    outbox.send(&Message::DeviceSession { token: &token });
}

// Sends activity on change and at most once per interval. It starts from
// idle, so a server that never does anything never reports.
#[derive(Debug)]
struct ActivityGate {
    interval: Duration,
    sent: Activity,
    sent_at: Option<Instant>,
}

impl ActivityGate {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            sent: Activity::default(),
            sent_at: None,
        }
    }

    // When the next report may go, if not now.
    fn next_slot(&self, now: Instant) -> Option<Instant> {
        let at = self.sent_at? + self.interval;
        (at > now).then_some(at)
    }

    // Whether `activity` is to be sent at `now`; if so it counts as sent.
    fn offer(&mut self, activity: Activity, now: Instant) -> bool {
        if activity == self.sent || self.next_slot(now).is_some() {
            return false;
        }
        self.sent = activity;
        self.sent_at = Some(now);
        true
    }
}

// The finished items lately reported, oldest first.
#[derive(Debug, Default)]
struct Announced {
    ids: VecDeque<u64>,
}

impl Announced {
    // Whether `id` is new; if so it counts as reported.
    fn first(&mut self, id: u64) -> bool {
        if self.ids.contains(&id) {
            return false;
        }
        if self.ids.len() == ANNOUNCED_HELD {
            self.ids.pop_front();
        }
        self.ids.push_back(id);
        true
    }
}

// A line of the server's as its JSON object alone, for an app that is handed
// messages and reads no stream.
fn json_of(line: &[u8]) -> &[u8] {
    let line = line.strip_prefix(PREFIX.as_bytes()).unwrap_or(line);
    line.strip_suffix(b"\n").unwrap_or(line)
}

// ---- App to server ----

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Incoming {
    Network {
        interfaces: Vec<RawInterface>,
    },
    Storage {
        volumes: Vec<RawVolume>,
    },
    Wifi {
        off: bool,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Deserialize)]
struct RawInterface {
    name: String,
    #[serde(default)]
    gateway_v4: Option<Ipv4Addr>,
    #[serde(default)]
    gateway_v6: Option<Ipv6Addr>,
    #[serde(default)]
    addresses: Vec<RawAddress>,
}

#[derive(Debug, Deserialize)]
struct RawVolume {
    path: String,
    #[serde(default)]
    label: String,
}

// A line from the app, as far as the server acts on it.
#[derive(Debug, PartialEq, Eq)]
enum AppLine {
    Network(NetworkReport),
    Storage(StorageReport),
    // Whether the device keeps Weaver to Wi-Fi and is off it.
    OffWifi(bool),
}

impl AppLine {
    fn parse(line: &[u8]) -> Option<Self> {
        match serde_json::from_slice(line).ok()? {
            Incoming::Network { interfaces } => {
                Some(Self::Network(NetworkReport::from_raw(interfaces)))
            }
            Incoming::Storage { volumes } => Some(Self::Storage(StorageReport::from_raw(volumes))),
            Incoming::Wifi { off } => Some(Self::OffWifi(off)),
            Incoming::Unknown => None,
        }
    }
}

// The storage volumes as the app last reported them: its media folder on
// each mounted volume, the places folder browsing starts from.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct StorageReport {
    pub volumes: Vec<VolumeReport>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct VolumeReport {
    pub path: String,
    pub label: String,
}

impl StorageReport {
    // The report a line of the app's carries, if it is a storage line.
    fn parse(line: &[u8]) -> Option<Self> {
        match AppLine::parse(line)? {
            AppLine::Storage(storage) => Some(storage),
            AppLine::Network(_) | AppLine::OffWifi(_) => None,
        }
    }

    // Keeps only absolute paths of plain components, none twice, and past
    // the limit drops the rest. A label that is empty, too long or holds a
    // control character is replaced by the path's last component.
    fn from_raw(volumes: Vec<RawVolume>) -> Self {
        let mut kept: Vec<VolumeReport> = Vec::new();
        for volume in volumes {
            if kept.len() == MAX_VOLUMES {
                break;
            }
            if !valid_volume_path(&volume.path)
                || kept.iter().any(|known| known.path == volume.path)
            {
                continue;
            }
            let label = if volume.label.is_empty()
                || volume.label.len() > MAX_VOLUME_LABEL_BYTES
                || volume.label.chars().any(char::is_control)
            {
                volume
                    .path
                    .rsplit('/')
                    .find(|part| !part.is_empty())
                    .unwrap_or("/")
                    .to_string()
            } else {
                volume.label
            };
            kept.push(VolumeReport {
                path: volume.path,
                label,
            });
        }
        Self { volumes: kept }
    }

    fn to_line(&self) -> String {
        #[derive(Serialize)]
        struct Line<'a> {
            r#type: &'static str,
            volumes: &'a [VolumeReport],
        }
        serde_json::to_string(&Line {
            r#type: "storage",
            volumes: &self.volumes,
        })
        .unwrap_or_default()
    }

    fn host_volumes(&self) -> Vec<weaver_server_core::operations::HostVolume> {
        self.volumes
            .iter()
            .map(|volume| weaver_server_core::operations::HostVolume {
                path: volume.path.clone().into(),
                label: volume.label.clone(),
            })
            .collect()
    }
}

// An absolute path of plain components: no `.` or `..`, no empty part but
// a trailing slash, no NUL, and not the root itself.
fn valid_volume_path(path: &str) -> bool {
    let Some(rest) = path.strip_prefix('/') else {
        return false;
    };
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    !rest.is_empty()
        && path.len() <= MAX_VOLUME_PATH_BYTES
        && !path.contains('\0')
        && rest
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

#[derive(Debug, Deserialize)]
struct RawAddress {
    ip: IpAddr,
    prefix: u8,
    #[serde(default)]
    deprecated: bool,
    #[serde(default)]
    tentative: bool,
}

// The network as the app last reported it: what Android keeps from the
// process itself.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct NetworkReport {
    pub interfaces: Vec<InterfaceReport>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct InterfaceReport {
    pub name: String,
    pub gateway_v4: Option<Ipv4Addr>,
    pub gateway_v6: Option<Ipv6Addr>,
    pub addresses: Vec<AddressReport>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct AddressReport {
    pub ip: IpAddr,
    pub prefix: u8,
    pub deprecated: bool,
    pub tentative: bool,
}

impl NetworkReport {
    // The report a line of the app's carries, if it carries one. Past the
    // limits, interfaces and addresses are dropped; an interface with a
    // name Linux could not have, and an address with an impossible prefix,
    // are dropped too.
    fn parse(line: &[u8]) -> Option<Self> {
        match AppLine::parse(line)? {
            AppLine::Network(network) => Some(network),
            AppLine::Storage(_) | AppLine::OffWifi(_) => None,
        }
    }

    fn from_raw(interfaces: Vec<RawInterface>) -> Self {
        let interfaces = interfaces
            .into_iter()
            .filter(|interface| valid_interface_name(&interface.name))
            .take(MAX_INTERFACES)
            .map(|interface| InterfaceReport {
                name: interface.name,
                gateway_v4: interface.gateway_v4,
                gateway_v6: interface.gateway_v6,
                addresses: interface
                    .addresses
                    .into_iter()
                    .filter(|address| address.prefix <= if address.ip.is_ipv4() { 32 } else { 128 })
                    .take(MAX_ADDRESSES)
                    .map(|address| AddressReport {
                        ip: address.ip,
                        prefix: address.prefix,
                        deprecated: address.deprecated,
                        tentative: address.tentative,
                    })
                    .collect(),
            })
            .collect();
        Self { interfaces }
    }

    // The report as the app's own line spells it, for a process that
    // starts in this one's place.
    fn to_line(&self) -> String {
        #[derive(Serialize)]
        struct Line<'a> {
            r#type: &'static str,
            interfaces: &'a [InterfaceReport],
        }
        serde_json::to_string(&Line {
            r#type: "network",
            interfaces: &self.interfaces,
        })
        .unwrap_or_default()
    }

    fn gateways(&self) -> Vec<weaver_server_core::host_network::HostGateways> {
        self.interfaces
            .iter()
            .filter(|interface| interface.gateway_v4.is_some() || interface.gateway_v6.is_some())
            .map(|interface| weaver_server_core::host_network::HostGateways {
                interface: interface.name.clone(),
                v4: interface.gateway_v4,
                v6: interface.gateway_v6,
            })
            .collect()
    }

    fn address_flags(&self) -> Vec<weaver_server_core::host_network::HostAddressFlags> {
        self.interfaces
            .iter()
            .flat_map(|interface| {
                interface.addresses.iter().filter_map(|address| {
                    let IpAddr::V6(ip) = address.ip else {
                        return None;
                    };
                    Some(weaver_server_core::host_network::HostAddressFlags {
                        interface: interface.name.clone(),
                        address: ip,
                        deprecated: address.deprecated,
                        tentative: address.tentative,
                    })
                })
            })
            .collect()
    }
}

fn valid_interface_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_INTERFACE_NAME_BYTES
        && !name
            .bytes()
            .any(|byte| byte == 0 || byte == b'/' || byte.is_ascii_whitespace())
}

// One read of the app's stream.
#[derive(Debug, PartialEq, Eq)]
enum Read {
    Line,
    TooLong,
    End,
}

// Reads one line into `line`, without its newline. A line longer than
// `max` is read through to its newline and reported as too long, with
// nothing kept. A last line without a newline still counts.
fn read_bounded(input: &mut impl BufRead, line: &mut Vec<u8>, max: usize) -> Read {
    line.clear();
    let mut too_long = false;
    loop {
        let buffer = match input.fill_buf() {
            Ok(buffer) => buffer,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Read::End,
        };
        if buffer.is_empty() {
            return match (too_long, line.is_empty()) {
                (true, _) => Read::TooLong,
                (false, true) => Read::End,
                (false, false) => Read::Line,
            };
        }
        let (taken, ended) = match buffer.iter().position(|&byte| byte == b'\n') {
            Some(at) => (at, true),
            None => (buffer.len(), false),
        };
        if !too_long {
            if line.len() + taken > max {
                too_long = true;
                line.clear();
            } else {
                line.extend_from_slice(&buffer[..taken]);
            }
        }
        input.consume(taken + usize::from(ended));
        if ended {
            return if too_long { Read::TooLong } else { Read::Line };
        }
    }
}

// Reads the app's lines until its stream ends, handing each line the server
// acts on to `report`.
fn read_app_lines(mut input: impl BufRead, mut report: impl FnMut(AppLine)) {
    let mut line = Vec::new();
    loop {
        match read_bounded(&mut input, &mut line, MAX_LINE_BYTES) {
            Read::End => return,
            Read::TooLong => {}
            Read::Line => {
                if let Some(parsed) = AppLine::parse(&line) {
                    report(parsed);
                }
            }
        }
    }
}

// One line the app hands over whole, held to the bound the reader above holds
// a stream's lines to.
fn parse_app_line(line: &[u8]) -> Option<AppLine> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    if line.len() > MAX_LINE_BYTES {
        return None;
    }
    AppLine::parse(line)
}

// ---- Wiring ----

#[cfg(any(target_os = "android", target_os = "ios"))]
pub(crate) use wiring::*;

#[cfg(not(any(target_os = "android", target_os = "ios")))]
pub(crate) async fn host_closed() {
    std::future::pending::<()>().await;
}

#[cfg(not(any(target_os = "android", target_os = "ios")))]
pub(crate) const fn off_wifi() -> bool {
    false
}

#[cfg(any(target_os = "android", target_os = "ios"))]
mod wiring {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, LazyLock, OnceLock};

    use tokio::sync::{Notify, broadcast, watch};
    use tracing::{debug, info, warn};
    use weaver_server_core::SharedPipelineState;
    use weaver_server_core::events::model::PipelineEvent;
    use weaver_server_core::jobs::JobId;
    use weaver_server_core::jobs::handle::{Hold, HoldOrigin, HoldOwner};
    use weaver_server_core::torrents::service::{FinishedTorrent, TorrentService};
    #[cfg(target_os = "android")]
    use weaver_server_disk::store::{Disk, Location};

    use super::*;

    static OUTBOX: OnceLock<Arc<Outbox>> = OnceLock::new();
    static OFF_WIFI: LazyLock<watch::Sender<bool>> = LazyLock::new(|| watch::channel(false).0);
    static CLOSED: AtomicBool = AtomicBool::new(false);
    static CLOSED_NOTIFY: Notify = Notify::const_new();

    #[cfg(target_os = "android")]
    pub(crate) use child_process::*;
    #[cfg(target_os = "ios")]
    pub(crate) use in_process::*;

    fn send(message: &Message<'_>) {
        if let Some(outbox) = OUTBOX.get() {
            outbox.send(message);
        }
    }

    pub(crate) fn ready(address: SocketAddr) {
        send(&Message::Ready {
            address: address.to_string(),
        });
    }

    // Before `ready`, so the app holds the token when it first loads a page.
    pub(crate) fn open_device_session(security: &mut RuntimeSecurityConfig) {
        if let Some(outbox) = OUTBOX.get() {
            open_device_session_with(security, &weaver_server_core::auth::OsRandom, outbox);
        }
    }

    pub(crate) fn setup_code(code: &str) {
        send(&Message::SetupCode { code });
    }

    pub(crate) fn setup_complete() {
        send(&Message::SetupComplete);
    }

    // Marks the app gone, which stops the server.
    fn close() {
        CLOSED.store(true, Ordering::SeqCst);
        CLOSED_NOTIFY.notify_waiters();
    }

    // Resolves once the app is gone.
    pub(crate) async fn host_closed() {
        loop {
            let notified = CLOSED_NOTIFY.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if CLOSED.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    // Acts on one line of the app's.
    fn apply(line: AppLine) {
        match line {
            AppLine::Network(network) => apply_network(network),
            AppLine::Storage(storage) => apply_storage(storage),
            AppLine::OffWifi(off) => apply_off_wifi(off),
        }
    }

    fn apply_network(network: NetworkReport) {
        debug!(
            interfaces = network.interfaces.len(),
            "the app reported the network"
        );
        weaver_server_core::host_network::set_host_gateways(network.gateways());
        weaver_server_core::host_network::set_host_address_flags(&network.address_flags());
        #[cfg(target_os = "android")]
        child_process::keep_network(network);
    }

    fn apply_storage(storage: StorageReport) {
        debug!(
            volumes = storage.volumes.len(),
            "the app reported its storage volumes"
        );
        weaver_server_core::operations::set_host_volumes(storage.host_volumes());
        #[cfg(target_os = "android")]
        child_process::keep_storage(storage);
    }

    fn apply_off_wifi(off: bool) {
        OFF_WIFI.send_if_modified(|now| {
            let changed = *now != off;
            *now = off;
            changed
        });
    }

    // Whether the device keeps Weaver to Wi-Fi and is off it.
    pub(crate) fn off_wifi() -> bool {
        *OFF_WIFI.borrow()
    }

    // Holds the whole queue while the device is off Wi-Fi, apart from any
    // pause of the operator's.
    async fn follow_wifi(state: SharedPipelineState) {
        let mut off = OFF_WIFI.subscribe();
        loop {
            if *off.borrow_and_update() {
                info!("off Wi-Fi; downloads and uploads wait for it");
                state.hold(Hold::wifi());
            } else {
                state.release(HoldOrigin::Wifi, HoldOwner::All);
            }
            if off.changed().await.is_err() {
                return;
            }
        }
    }

    // Follows the downloads for the app: activity as it changes, and each
    // item as it finishes.
    pub(crate) fn follow(
        state: SharedPipelineState,
        events: broadcast::Receiver<PipelineEvent>,
        torrents: Option<TorrentService>,
    ) {
        let Some(outbox) = OUTBOX.get().cloned() else {
            return;
        };
        tokio::spawn(follow_wifi(state.clone()));
        let finished = torrents.as_ref().map(TorrentService::subscribe_finished);
        tokio::spawn(follow_activity(
            state.clone(),
            torrents,
            Arc::clone(&outbox),
        ));
        tokio::spawn(follow_finished(state, events, finished, outbox));
    }

    async fn changed(rows: &mut Option<watch::Receiver<u64>>) {
        match rows {
            Some(rows) => {
                if rows.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
            None => std::future::pending::<()>().await,
        }
    }

    // Wakes only when the queue, the holds or the torrent rows move; an
    // idle server sleeps.
    async fn follow_activity(
        state: SharedPipelineState,
        torrents: Option<TorrentService>,
        outbox: Arc<Outbox>,
    ) {
        let mut jobs = state.subscribe_job_changes();
        let mut holds = state.subscribe_holds();
        let mut rows = torrents
            .as_ref()
            .map(|torrents| torrents.snapshot().subscribe());
        let mut gate = ActivityGate::new(ACTIVITY_INTERVAL);
        loop {
            tokio::select! {
                moved = jobs.changed() => if moved.is_err() { return },
                moved = holds.changed() => if moved.is_err() { return },
                () = changed(&mut rows) => {}
            }
            if let Some(at) = gate.next_slot(Instant::now()) {
                tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
            }
            jobs.borrow_and_update();
            holds.borrow_and_update();
            if let Some(rows) = rows.as_mut() {
                rows.borrow_and_update();
            }
            let activity = activity(&state, torrents.as_ref());
            if gate.offer(activity, Instant::now()) {
                outbox.send(&Message::Activity(activity));
            }
        }
    }

    fn activity(state: &SharedPipelineState, torrents: Option<&TorrentService>) -> Activity {
        let (phased, usenet_bps) = state.activity_summary();
        // The published rate can stay above zero after the last job leaves
        // its phase; it counts only while one is in one.
        let usenet_bps = if phased > 0 { usenet_bps } else { 0 };
        let sums = torrents
            .map(|torrents| torrents.snapshot().sums())
            .unwrap_or_default();
        Activity {
            active: (phased as u64).saturating_add(sums.active),
            down_bps: usenet_bps.saturating_add(sums.download_bps),
            up_bps: sums.upload_bps,
            paused: state.is_paused(),
        }
    }

    async fn finished_torrent(
        finished: &mut Option<broadcast::Receiver<FinishedTorrent>>,
    ) -> Option<FinishedTorrent> {
        let Some(receiver) = finished else {
            return std::future::pending().await;
        };
        loop {
            match receiver.recv().await {
                Ok(torrent) => return Some(torrent),
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => {
                    *finished = None;
                    return std::future::pending().await;
                }
            }
        }
    }

    async fn follow_finished(
        state: SharedPipelineState,
        mut events: broadcast::Receiver<PipelineEvent>,
        mut torrents: Option<broadcast::Receiver<FinishedTorrent>>,
        outbox: Arc<Outbox>,
    ) {
        let mut announced = Announced::default();
        loop {
            tokio::select! {
                event = events.recv() => match event {
                    Ok(PipelineEvent::JobCompleted { job_id } | PipelineEvent::JobFailed { job_id, .. }) => {
                        finished_job(&state, job_id, &mut announced, &outbox);
                    }
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                Some(torrent) = finished_torrent(&mut torrents) => {
                    if announced.first(torrent.job_id.0) {
                        outbox.send(&Message::Finished {
                            id: torrent.job_id.0,
                            name: &torrent.name,
                            status: FinishedStatus::Complete,
                        });
                    }
                }
            }
        }
    }

    // A job the pipeline just finished, as history holds it.
    fn finished_job(
        state: &SharedPipelineState,
        job_id: JobId,
        announced: &mut Announced,
        outbox: &Outbox,
    ) {
        let history = state.queue.history();
        let Some(job) = history
            .iter()
            .take(HISTORY_LOOKBACK)
            .find(|job| job.job_id == job_id)
        else {
            return;
        };
        let Some(status) = finished_status(job.protocol, &job.status) else {
            return;
        };
        if announced.first(job_id.0) {
            outbox.send(&Message::Finished {
                id: job_id.0,
                name: &job.name,
                status,
            });
        }
    }

    // On Android the server is the app's child process: the app is at the
    // other end of stdin and stdout, and the server restarts itself in place.
    #[cfg(target_os = "android")]
    mod child_process {
        use std::io::Write;
        use std::sync::Mutex;

        use super::*;

        // What the app last reported, for a process that starts in this
        // one's place.
        static NETWORK: Mutex<Option<NetworkReport>> = Mutex::new(None);
        static STORAGE: Mutex<Option<StorageReport>> = Mutex::new(None);

        pub(super) fn keep_network(network: NetworkReport) {
            *NETWORK.lock().unwrap_or_else(PoisonError::into_inner) = Some(network);
        }

        pub(super) fn keep_storage(storage: StorageReport) {
            *STORAGE.lock().unwrap_or_else(PoisonError::into_inner) = Some(storage);
        }

        // Opens the channel: the stdout writer, the stdin reader, and the
        // network report a process this one replaced carried over. Once.
        pub(crate) fn start() {
            if OUTBOX.get().is_some() {
                return;
            }
            let outbox = Arc::new(Outbox::default());
            if OUTBOX.set(Arc::clone(&outbox)).is_err() {
                return;
            }
            if let Some(carried) = std::env::var_os(NETWORK_ENV)
                && let Some(network) = NetworkReport::parse(carried.as_encoded_bytes())
            {
                apply_network(network);
            }
            if let Some(carried) = std::env::var_os(STORAGE_ENV)
                && let Some(storage) = StorageReport::parse(carried.as_encoded_bytes())
            {
                apply_storage(storage);
            }
            apply_off_wifi(std::env::var_os(OFF_WIFI_ENV).is_some_and(|value| value == "1"));
            let spawned = std::thread::Builder::new()
                .name("android-host-out".into())
                .spawn(move || {
                    outbox.drain_into(|line| {
                        let mut stdout = io::stdout().lock();
                        stdout.write_all(line)?;
                        stdout.flush()
                    });
                });
            if let Err(error) = spawned {
                warn!(%error, "could not start the Android host writer");
            }
            let spawned = std::thread::Builder::new()
                .name("android-host-in".into())
                .spawn(|| {
                    read_app_lines(io::stdin().lock(), apply);
                    info!("the Android app closed the server's stdin; stopping");
                    close();
                });
            if let Err(error) = spawned {
                warn!(%error, "could not start the Android host reader");
            }
        }

        static INSTANCE_LOCK: OnceLock<std::fs::File> = OnceLock::new();

        // Takes the data directory's instance lock before the database opens,
        // waiting while a server Android is still stopping holds it, and holds
        // it for the life of the process.
        pub(crate) async fn hold_instance_lock(dir: std::path::PathBuf) -> io::Result<()> {
            let inherited = std::env::var(instance_lock::LOCK_FD_ENV)
                .ok()
                .and_then(|fd| fd.parse().ok());
            let file = tokio::task::spawn_blocking(move || {
                Disk::local().create_dir_all_blocking(&Location::local(dir.as_path()))?;
                instance_lock::acquire(&dir, inherited, || {
                    info!("waiting for the previous Weaver server to finish shutting down");
                })
            })
            .await
            .map_err(io::Error::other)??;
            let _ = INSTANCE_LOCK.set(file);
            Ok(())
        }

        mod instance_lock_exec {
            use super::*;

            // The lock descriptor stays open across the exec, and its number
            // goes in the environment for the new image to adopt.
            pub(super) fn carry_across_exec(command: &mut std::process::Command) {
                use std::os::fd::AsRawFd;
                let Some(file) = INSTANCE_LOCK.get() else {
                    return;
                };
                match instance_lock::set_close_on_exec(file, false) {
                    Ok(()) => {
                        command.env(instance_lock::LOCK_FD_ENV, file.as_raw_fd().to_string());
                    }
                    Err(error) => {
                        warn!(%error, "could not hand the instance lock across the restart")
                    }
                }
            }

            // The exec failed: no child process may hold the lock.
            pub(crate) fn exec_failed() {
                if let Some(file) = INSTANCE_LOCK.get() {
                    let _ = instance_lock::set_close_on_exec(file, true);
                }
            }
        }
        pub(crate) use instance_lock_exec::exec_failed;

        // Hands the last network and storage reports, and the instance lock, to
        // the process that starts in this one's place.
        pub(crate) fn carry_across_exec(command: &mut std::process::Command) {
            if let Some(network) = NETWORK
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
            {
                command.env(NETWORK_ENV, network.to_line());
            }
            if let Some(storage) = STORAGE
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
            {
                command.env(STORAGE_ENV, storage.to_line());
            }
            command.env(OFF_WIFI_ENV, if off_wifi() { "1" } else { "0" });
            instance_lock_exec::carry_across_exec(command);
        }
    }

    // On iOS the server runs inside the app: each message goes to a callback,
    // and the app's lines come in by a call. Nothing restarts in place, and
    // the system runs the app once, so no lock is held.
    #[cfg(target_os = "ios")]
    mod in_process {
        use std::sync::Mutex;

        use super::*;

        pub(crate) type AppCallback = Box<dyn FnMut(&[u8]) + Send>;

        // Held for the length of each call, so once `release_app` returns no
        // call is running and none follows.
        static APP: Mutex<Option<AppCallback>> = Mutex::new(None);

        // Names who the server's messages go to. Before the server starts.
        pub(crate) fn register_app(callback: AppCallback) {
            *APP.lock().unwrap_or_else(PoisonError::into_inner) = Some(callback);
        }

        // Ends the messages to the app.
        pub(crate) fn release_app() {
            *APP.lock().unwrap_or_else(PoisonError::into_inner) = None;
            if let Some(outbox) = OUTBOX.get() {
                outbox.close();
            }
        }

        // Opens the channel: the thread that hands the app its messages. Once.
        pub(crate) fn start() {
            let outbox = Arc::new(Outbox::default());
            if OUTBOX.set(Arc::clone(&outbox)).is_err() {
                return;
            }
            let spawned = std::thread::Builder::new()
                .name("ios-host-out".into())
                .spawn(move || {
                    outbox.drain_into(|line| {
                        match APP.lock().unwrap_or_else(PoisonError::into_inner).as_mut() {
                            Some(app) => {
                                app(json_of(line));
                                Ok(())
                            }
                            None => Err(io::ErrorKind::BrokenPipe.into()),
                        }
                    });
                });
            if let Err(error) = spawned {
                warn!(%error, "could not start the iOS host writer");
            }
        }

        // One JSON line from the app.
        pub(crate) fn deliver_app_line(line: &[u8]) {
            if let Some(line) = parse_app_line(line) {
                apply(line);
            }
        }

        // Stops the server, as the end of stdin does on Android.
        pub(crate) fn close_host() {
            info!("the iOS app asked the server to stop");
            close();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use weaver_server_core::auth::RandomUnavailable;

    use super::*;

    fn written(outbox: &Outbox) -> Vec<String> {
        let mut waiting = outbox.waiting.lock().unwrap();
        waiting.take()
    }

    #[test]
    fn each_message_is_one_prefixed_line_of_json() {
        let address: SocketAddr = "127.4.5.6:8090".parse().unwrap();
        assert_eq!(
            line(&Message::Ready {
                address: address.to_string()
            }),
            "WEAVER_ANDROID {\"type\":\"ready\",\"address\":\"127.4.5.6:8090\"}\n"
        );
        assert_eq!(
            line(&Message::SetupCode { code: "ABCD-1234" }),
            "WEAVER_ANDROID {\"type\":\"setup_code\",\"code\":\"ABCD-1234\"}\n"
        );
        assert_eq!(
            line(&Message::SetupComplete),
            "WEAVER_ANDROID {\"type\":\"setup_complete\"}\n"
        );
        assert_eq!(
            line(&Message::Activity(Activity {
                active: 2,
                down_bps: 1_000,
                up_bps: 5,
                paused: false
            })),
            "WEAVER_ANDROID {\"type\":\"activity\",\"active\":2,\"down_bps\":1000,\"up_bps\":5,\"paused\":false}\n"
        );
        assert_eq!(
            line(&Message::Finished {
                id: 7,
                name: "a.mkv",
                status: FinishedStatus::Partial
            }),
            "WEAVER_ANDROID {\"type\":\"finished\",\"id\":7,\"name\":\"a.mkv\",\"status\":\"partial\"}\n"
        );
    }

    #[test]
    fn a_message_handed_over_is_the_json_object_alone() {
        assert_eq!(
            json_of(line(&Message::SetupComplete).as_bytes()),
            b"{\"type\":\"setup_complete\"}"
        );
        // Only the ends go: a name that reads like a line keeps its text.
        let text = line(&Message::Finished {
            id: 1,
            name: "WEAVER_ANDROID x\n",
            status: FinishedStatus::Complete,
        });
        assert_eq!(
            json_of(text.as_bytes()),
            b"{\"type\":\"finished\",\"id\":1,\"name\":\"WEAVER_ANDROID x\\n\",\"status\":\"complete\"}"
        );
    }

    #[test]
    fn a_line_handed_over_is_held_to_the_readers_bound() {
        let off = b"{\"type\":\"wifi\",\"off\":true}";
        assert_eq!(parse_app_line(off), Some(AppLine::OffWifi(true)));
        // The newline a stream's line ends with is not counted.
        let mut longest = off.to_vec();
        longest.resize(MAX_LINE_BYTES, b' ');
        longest.push(b'\n');
        assert_eq!(parse_app_line(&longest), Some(AppLine::OffWifi(true)));
        let mut too_long = off.to_vec();
        too_long.resize(MAX_LINE_BYTES + 1, b' ');
        assert_eq!(parse_app_line(&too_long), None);
        assert_eq!(parse_app_line(b""), None);
        assert_eq!(parse_app_line(b"not json"), None);
        assert_eq!(parse_app_line(b"{\"type\":\"later\"}"), None);
    }

    // A name with a newline in it cannot write a line of its own.
    #[test]
    fn a_name_cannot_start_a_line() {
        let text = line(&Message::Finished {
            id: 1,
            name: "x\nWEAVER_ANDROID {\"type\":\"setup_complete\"}\r",
            status: FinishedStatus::Complete,
        });
        assert_eq!(text.matches('\n').count(), 1);
        assert!(text.ends_with('\n'));
        assert!(!text.contains('\r'));
    }

    #[test]
    fn activity_waits_apart_and_only_the_latest_is_kept() {
        let outbox = Outbox::default();
        outbox.send(&Message::Ready {
            address: "127.0.0.2:1".into(),
        });
        for active in 1..=3 {
            outbox.send(&Message::Activity(Activity {
                active,
                ..Activity::default()
            }));
        }
        outbox.send(&Message::SetupComplete);
        let lines = written(&outbox);
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("\"ready\""));
        assert!(lines[1].contains("\"setup_complete\""));
        assert!(lines[2].contains("\"active\":3"));
    }

    #[test]
    fn a_slow_reader_loses_the_oldest_lines_only() {
        let outbox = Outbox::default();
        for id in 0..(MAX_WAITING_LINES as u64 + 10) {
            outbox.send(&Message::Finished {
                id,
                name: "n",
                status: FinishedStatus::Complete,
            });
        }
        let lines = written(&outbox);
        assert_eq!(lines.len(), MAX_WAITING_LINES);
        assert!(lines[0].contains("\"id\":10,"));
    }

    #[test]
    fn a_closed_stdout_drops_what_follows() {
        let outbox = Outbox::default();
        outbox.send(&Message::SetupComplete);
        let mut writes = 0;
        outbox.drain_into(|_| {
            writes += 1;
            Err(io::ErrorKind::BrokenPipe.into())
        });
        assert_eq!(writes, 1);
        outbox.send(&Message::SetupComplete);
        assert!(outbox.waiting.lock().unwrap().is_empty());
    }

    #[test]
    fn a_closed_outbox_ends_the_writer_and_drops_what_waits() {
        let outbox = Outbox::default();
        outbox.send(&Message::SetupComplete);
        outbox.close();
        outbox.send(&Message::SetupComplete);
        let mut writes = 0;
        outbox.drain_into(|_| {
            writes += 1;
            Ok(())
        });
        assert_eq!(writes, 0);
    }

    #[test]
    fn the_writer_writes_what_waits_in_order() {
        let outbox = Outbox::default();
        outbox.send(&Message::SetupCode { code: "c" });
        outbox.send(&Message::SetupComplete);
        let mut seen = Vec::new();
        outbox.drain_into(|line| {
            seen.push(String::from_utf8(line.to_vec()).unwrap());
            if seen.len() == 2 {
                Err(io::ErrorKind::BrokenPipe.into())
            } else {
                Ok(())
            }
        });
        assert!(seen[0].contains("setup_code"));
        assert!(seen[1].contains("setup_complete"));
    }

    #[test]
    fn idle_is_never_reported_first() {
        let start = Instant::now();
        let mut gate = ActivityGate::new(Duration::from_secs(2));
        assert!(!gate.offer(Activity::default(), start));
        assert_eq!(gate.next_slot(start), None);
    }

    #[test]
    fn activity_goes_on_change_and_no_more_than_once_an_interval() {
        let start = Instant::now();
        let second = Duration::from_secs(1);
        let mut gate = ActivityGate::new(2 * second);
        let busy = Activity {
            active: 1,
            down_bps: 100,
            ..Activity::default()
        };
        assert!(gate.offer(busy, start));
        let faster = Activity {
            down_bps: 200,
            ..busy
        };
        assert_eq!(gate.next_slot(start + second), Some(start + 2 * second));
        assert!(!gate.offer(faster, start + second));
        assert!(gate.offer(faster, start + 2 * second));
        // The same figures again are not news.
        assert!(!gate.offer(faster, start + 10 * second));
        // Going idle is news, once.
        assert!(gate.offer(Activity::default(), start + 11 * second));
        assert!(!gate.offer(Activity::default(), start + 20 * second));
    }

    struct Sevens;

    impl RandomSource for Sevens {
        fn fill(&self, buffer: &mut [u8]) -> Result<(), RandomUnavailable> {
            buffer.fill(7);
            Ok(())
        }
    }

    struct NoRandom;

    impl RandomSource for NoRandom {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomUnavailable> {
            Err(RandomUnavailable)
        }
    }

    fn asked_for() -> RuntimeSecurityConfig {
        let mut security = RuntimeSecurityConfig::default();
        security.device_session = DeviceSession::Unavailable;
        security
    }

    #[test]
    fn the_app_gets_the_device_token_once_and_the_server_keeps_its_hash() {
        let outbox = Outbox::default();
        let mut security = asked_for();
        open_device_session_with(&mut security, &Sevens, &outbox);
        // Asked again in the same run, it draws and says nothing more.
        open_device_session_with(&mut security, &Sevens, &outbox);
        let token = "07".repeat(32);
        assert_eq!(
            written(&outbox),
            [format!(
                "WEAVER_ANDROID {{\"type\":\"device_session\",\"token\":\"{token}\"}}\n"
            )]
        );
        assert!(matches!(
            security.device_session,
            DeviceSession::Open { .. }
        ));
        assert!(!format!("{security:?}").contains(&token));
    }

    #[test]
    fn without_random_bytes_no_device_session_opens_and_the_app_is_told() {
        let outbox = Outbox::default();
        let mut security = asked_for();
        open_device_session_with(&mut security, &NoRandom, &outbox);
        assert_eq!(security.device_session, DeviceSession::Unavailable);
        assert_eq!(
            written(&outbox),
            [
                "WEAVER_ANDROID {\"type\":\"device_session_unavailable\",\"reason\":\"random_unavailable\"}\n"
            ]
        );
    }

    #[test]
    fn an_install_that_did_not_ask_gets_no_device_session() {
        let outbox = Outbox::default();
        let mut security = RuntimeSecurityConfig::default();
        open_device_session_with(&mut security, &Sevens, &outbox);
        assert_eq!(security.device_session, DeviceSession::Off);
        assert!(written(&outbox).is_empty());
    }

    #[test]
    fn a_failure_is_reported_and_a_cancelled_download_is_not() {
        let failed = JobStatus::Failed {
            error: JobFailure::missing_articles("too many articles missing"),
        };
        let cancelled = [
            HistoryStatus::Cancelled.job_status(None),
            HistoryStatus::Cancelled.job_status(Some(JobFailure::OperatorCancelled)),
        ];
        for protocol in [Protocol::Nzb, Protocol::Torrent] {
            assert_eq!(
                finished_status(protocol, &failed),
                Some(FinishedStatus::Failed)
            );
            for status in &cancelled {
                assert_eq!(finished_status(protocol, status), None);
            }
            assert_eq!(finished_status(protocol, &JobStatus::Downloading), None);
        }
        assert_eq!(
            finished_status(Protocol::Nzb, &JobStatus::Complete),
            Some(FinishedStatus::Complete)
        );
        assert_eq!(
            finished_status(Protocol::Nzb, &JobStatus::Partial),
            Some(FinishedStatus::Partial)
        );
        // A torrent's own ending is reported as it happens.
        assert_eq!(
            finished_status(Protocol::Torrent, &JobStatus::Complete),
            None
        );
    }

    #[test]
    fn each_finished_item_is_reported_once() {
        let mut announced = Announced::default();
        assert!(announced.first(4));
        assert!(!announced.first(4));
        for id in 100..(100 + ANNOUNCED_HELD as u64) {
            assert!(announced.first(id));
        }
        // Long forgotten.
        assert!(announced.first(4));
    }

    #[test]
    fn a_network_report_parses_into_its_interfaces() {
        let line = br#"{"type":"network","interfaces":[
            {"name":"wlan0","gateway_v4":"192.168.1.1","gateway_v6":"fe80::1",
             "addresses":[{"ip":"192.168.1.20","prefix":24,"deprecated":false,"tentative":false},
                          {"ip":"2001:db8::20","prefix":64,"deprecated":true,"tentative":false},
                          {"ip":"2001:db8::21","prefix":129}]},
            {"name":"rmnet_data0","gateway_v4":null,"gateway_v6":null,"addresses":[]},
            {"name":"this-name-is-too-long","addresses":[]},
            {"name":"","addresses":[]}],"extra":1}"#;
        let report = NetworkReport::parse(line).unwrap();
        assert_eq!(report.interfaces.len(), 2);
        let wlan = &report.interfaces[0];
        assert_eq!(wlan.gateway_v4, Some("192.168.1.1".parse().unwrap()));
        assert_eq!(wlan.addresses.len(), 2);
        assert!(wlan.addresses[1].deprecated);
        assert_eq!(report.gateways().len(), 1);
        let flags = report.address_flags();
        assert_eq!(flags.len(), 1);
        assert_eq!(flags[0].interface, "wlan0");
        assert!(flags[0].deprecated && !flags[0].tentative);
    }

    #[test]
    fn unknown_and_malformed_lines_are_not_reports() {
        assert_eq!(NetworkReport::parse(br#"{"type":"hello","x":1}"#), None);
        assert_eq!(NetworkReport::parse(b"not json"), None);
        assert_eq!(NetworkReport::parse(br#"{"interfaces":[]}"#), None);
        assert_eq!(
            NetworkReport::parse(
                br#"{"type":"network","interfaces":[{"name":"a","gateway_v4":"nope"}]}"#
            ),
            None
        );
    }

    #[test]
    fn a_wifi_line_says_whether_the_device_is_off_it() {
        let parse = |line: &[u8]| AppLine::parse(line);
        assert_eq!(
            parse(br#"{"type":"wifi","off":true}"#),
            Some(AppLine::OffWifi(true))
        );
        assert_eq!(
            parse(br#"{"type":"wifi","off":false}"#),
            Some(AppLine::OffWifi(false))
        );
        assert_eq!(parse(br#"{"type":"wifi"}"#), None);
    }

    #[test]
    fn a_report_is_cut_to_its_limits() {
        let address = r#"{"ip":"2001:db8::1","prefix":64}"#;
        let addresses = vec![address; MAX_ADDRESSES + 5].join(",");
        let interface = format!(r#"{{"name":"wlan0","addresses":[{addresses}]}}"#);
        let interfaces = vec![interface; MAX_INTERFACES + 5].join(",");
        let line = format!(r#"{{"type":"network","interfaces":[{interfaces}]}}"#);
        let report = NetworkReport::parse(line.as_bytes()).unwrap();
        assert_eq!(report.interfaces.len(), MAX_INTERFACES);
        assert!(
            report
                .interfaces
                .iter()
                .all(|interface| interface.addresses.len() == MAX_ADDRESSES)
        );
    }

    #[test]
    fn a_report_carried_across_a_restart_reads_back_the_same() {
        let line = br#"{"type":"network","interfaces":[{"name":"eth0","gateway_v4":"10.0.0.1","gateway_v6":null,"addresses":[{"ip":"10.0.0.5","prefix":8,"deprecated":false,"tentative":true}]}]}"#;
        let report = NetworkReport::parse(line).unwrap();
        let carried = report.to_line();
        assert_eq!(NetworkReport::parse(carried.as_bytes()), Some(report));
    }

    #[test]
    fn lines_are_read_whole_and_a_long_one_is_skipped() {
        let mut input = io::Cursor::new(b"one\n0123456789abc\ntwo\n\nlast".to_vec());
        let mut input = io::BufReader::with_capacity(4, &mut input);
        let mut line = Vec::new();
        let mut reads = Vec::new();
        loop {
            let read = read_bounded(&mut input, &mut line, 8);
            if read == Read::End {
                break;
            }
            reads.push((read, String::from_utf8(line.clone()).unwrap()));
        }
        assert_eq!(
            reads,
            [
                (Read::Line, "one".into()),
                (Read::TooLong, String::new()),
                (Read::Line, "two".into()),
                (Read::Line, String::new()),
                (Read::Line, "last".into()),
            ]
        );
    }

    #[test]
    fn the_reader_hands_over_each_report_until_the_end() {
        let input = b"{\"type\":\"network\",\"interfaces\":[]}\ngarbage\n{\"type\":\"other\"}\n{\"type\":\"network\",\"interfaces\":[{\"name\":\"lo\"}]}";
        let mut reports = Vec::new();
        read_app_lines(io::Cursor::new(input.to_vec()), |line| {
            if let AppLine::Network(report) = line {
                reports.push(report)
            }
        });
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[1].interfaces[0].name, "lo");
    }

    #[test]
    fn a_storage_line_keeps_absolute_plain_paths_once_each() {
        let line = br#"{"type":"storage","volumes":[
            {"path":"/storage/emulated/0/Android/media/app","label":"Internal storage"},
            {"path":"/storage/1A2B-3C4D/Android/media/app/","label":"SD card"},
            {"path":"/storage/emulated/0/Android/media/app","label":"again"},
            {"path":"relative/path","label":"x"},
            {"path":"/","label":"root"},
            {"path":"/storage/../data","label":"up"},
            {"path":"/storage/./x","label":"dot"},
            {"path":"/storage//x","label":"empty part"},
            {"path":"/storage/x\u0000y","label":"nul"},
            {"path":"/storage/named","label":""},
            {"path":"/storage/ctl","label":"bad\nlabel"}
        ]}"#;
        let report = StorageReport::parse(line).unwrap();
        let kept: Vec<(&str, &str)> = report
            .volumes
            .iter()
            .map(|volume| (volume.path.as_str(), volume.label.as_str()))
            .collect();
        assert_eq!(
            kept,
            [
                ("/storage/emulated/0/Android/media/app", "Internal storage"),
                ("/storage/1A2B-3C4D/Android/media/app/", "SD card"),
                ("/storage/named", "named"),
                ("/storage/ctl", "ctl"),
            ]
        );
        assert_eq!(NetworkReport::parse(line), None);
        assert_eq!(
            StorageReport::parse(br#"{"type":"network","interfaces":[]}"#),
            None
        );
    }

    #[test]
    fn a_storage_line_is_capped_in_count_path_and_label() {
        let volumes: Vec<String> = (0..MAX_VOLUMES + 5)
            .map(|index| format!(r#"{{"path":"/storage/v{index}","label":"V{index}"}}"#))
            .collect();
        let line = format!(r#"{{"type":"storage","volumes":[{}]}}"#, volumes.join(","));
        let report = StorageReport::parse(line.as_bytes()).unwrap();
        assert_eq!(report.volumes.len(), MAX_VOLUMES);

        let long_path = format!("/{}", "a".repeat(MAX_VOLUME_PATH_BYTES));
        let long_label = "L".repeat(MAX_VOLUME_LABEL_BYTES + 1);
        let line = format!(
            r#"{{"type":"storage","volumes":[{{"path":"{long_path}","label":"x"}},{{"path":"/storage/ok","label":"{long_label}"}}]}}"#
        );
        let report = StorageReport::parse(line.as_bytes()).unwrap();
        assert_eq!(report.volumes.len(), 1);
        assert_eq!(report.volumes[0].label, "ok");
    }

    #[test]
    fn a_storage_report_survives_the_trip_across_exec() {
        let line = br#"{"type":"storage","volumes":[{"path":"/storage/emulated/0/Android/media/app","label":"Internal storage"}]}"#;
        let report = StorageReport::parse(line).unwrap();
        let carried = report.to_line();
        assert_eq!(
            StorageReport::parse(carried.as_bytes()),
            Some(report.clone())
        );
        let volumes = report.host_volumes();
        assert_eq!(
            volumes[0].path,
            std::path::PathBuf::from("/storage/emulated/0/Android/media/app")
        );
        assert_eq!(volumes[0].label, "Internal storage");
    }

    #[test]
    fn the_reader_hands_over_storage_lines_too() {
        let input = b"{\"type\":\"storage\",\"volumes\":[{\"path\":\"/storage/a\",\"label\":\"A\"}]}\n{\"type\":\"network\",\"interfaces\":[]}\n";
        let mut lines = Vec::new();
        read_app_lines(io::Cursor::new(input.to_vec()), |line| lines.push(line));
        assert_eq!(lines.len(), 2);
        assert!(
            matches!(&lines[0], AppLine::Storage(storage) if storage.volumes[0].path == "/storage/a")
        );
        assert!(matches!(&lines[1], AppLine::Network(_)));
    }
}
