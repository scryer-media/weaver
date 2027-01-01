// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Times `serde_json` against `weaver-json` over the JSON Weaver reads and
//! writes: a facade queue answer, a GraphQL answer, a settings value, a
//! WebSocket tracker offer, a release listing, a log record, a small RPC
//! request, a GraphQL request answered through a schema, a JSON column bound
//! and read back through SQLite, and the small documents the store, the
//! facades and the diagnostics bundle write.
//!
//! The two take turns, in an order that turns over every round, and a row is
//! the median and quartiles of the rounds' own ratios, so what else the
//! machine is doing falls on both alike. Above 1 `weaver-json` is quicker.
//!
//! `cargo bench --locked -p xtask --bench json [-- <part of a row's name>]`

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

use graphql_turbo::{BatchRequest, EmptyMutation, EmptySubscription, Object, Schema, SimpleObject};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection};

const QUEUE_ROWS: usize = 1_000;

const ROUNDS: usize = 301;
const SAMPLE: Duration = Duration::from_millis(3);

struct Rows {
    wanted: Option<String>,
}

impl Rows {
    fn from_args() -> Self {
        let wanted = std::env::args().skip(1).find(|arg| !arg.starts_with('-'));
        println!(
            "{:<36} {:>7} {:>7} {:>7} {:>13} {:>13}",
            "row", "median", "p25", "p75", "serde_json ns", "weaver ns"
        );
        Self { wanted }
    }

    fn row<A, B>(
        &self,
        name: &str,
        mut serde_json: impl FnMut() -> A,
        mut weaver_json: impl FnMut() -> B,
    ) {
        if self
            .wanted
            .as_ref()
            .is_some_and(|part| !name.contains(part))
        {
            return;
        }
        let times = calls_per_sample(&mut serde_json).max(calls_per_sample(&mut weaver_json));
        let mut ratios = Vec::with_capacity(ROUNDS);
        let mut old = Vec::with_capacity(ROUNDS);
        let mut new = Vec::with_capacity(ROUNDS);
        for round in 0..ROUNDS {
            let (a, b) = if round.is_multiple_of(2) {
                let a = nanos_per_call(&mut serde_json, times);
                (a, nanos_per_call(&mut weaver_json, times))
            } else {
                let b = nanos_per_call(&mut weaver_json, times);
                (nanos_per_call(&mut serde_json, times), b)
            };
            ratios.push(a / b);
            old.push(a);
            new.push(b);
        }
        println!(
            "{name:<36} {:>7.3} {:>7.3} {:>7.3} {:>13.1} {:>13.1}",
            quantile(&mut ratios, 0.5),
            quantile(&mut ratios, 0.25),
            quantile(&mut ratios, 0.75),
            quantile(&mut old, 0.5),
            quantile(&mut new, 0.5),
        );
    }
}

fn nanos_per_call<T>(call: &mut impl FnMut() -> T, times: u32) -> f64 {
    let started = Instant::now();
    for _ in 0..times {
        black_box(call());
    }
    started.elapsed().as_nanos() as f64 / f64::from(times)
}

fn calls_per_sample<T>(call: &mut impl FnMut() -> T) -> u32 {
    let mut times = 1;
    loop {
        // The quickest of three: one a busy machine held up says too few.
        let took = (0..3)
            .map(|_| nanos_per_call(call, times) * f64::from(times))
            .fold(f64::INFINITY, f64::min);
        if took >= SAMPLE.as_nanos() as f64 {
            return times;
        }
        times *= 2;
    }
}

fn quantile(values: &mut [f64], at: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    values[((values.len() - 1) as f64 * at).round() as usize]
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueItem {
    id: u64,
    name: String,
    display_title: String,
    state: State,
    error: Option<String>,
    progress_percent: f64,
    total_bytes: u64,
    downloaded_bytes: u64,
    failed_bytes: u64,
    health: u32,
    has_password: bool,
    category: Option<String>,
    attributes: Vec<Attribute>,
    created_at: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum State {
    Queued,
    Downloading,
}

#[derive(Serialize, Deserialize)]
struct Attribute {
    key: String,
    value: String,
}

#[derive(Serialize, Deserialize)]
struct Answer {
    data: BTreeMap<String, Vec<QueueItem>>,
}

#[derive(Serialize, Deserialize)]
struct Settings {
    data_dir: String,
    intermediate_dir: Option<String>,
    complete_dir: Option<String>,
    max_download_speed: Option<u64>,
    ratio_goal: Option<f64>,
    servers: Vec<Server>,
    categories: Vec<Category>,
}

#[derive(Serialize, Deserialize)]
struct Server {
    id: u32,
    host: String,
    port: u16,
    tls: bool,
    connections: u16,
    active: bool,
    priority: u32,
    retention_days: Option<u32>,
}

#[derive(Serialize, Deserialize)]
struct Category {
    name: String,
    dest_dir: Option<String>,
    aliases: String,
}

#[derive(Serialize, Deserialize)]
struct Offer {
    action: String,
    info_hash: String,
    peer_id: String,
    offer_id: String,
    offer: Description,
}

#[derive(Serialize, Deserialize)]
struct Description {
    #[serde(rename = "type")]
    kind: String,
    sdp: String,
}

// A listing is read for a few fields; the rest of each entry is skipped.
#[derive(Serialize, Deserialize)]
struct Release {
    version: String,
    stable: bool,
    files: Vec<ReleaseFile>,
}

#[derive(Serialize, Deserialize)]
struct ReleaseFile {
    filename: String,
    sha256: String,
    size: u64,
}

#[derive(Serialize, Deserialize)]
struct Record {
    timestamp: String,
    level: String,
    target: String,
    fields: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct Rpc {
    id: u64,
    method: String,
    params: Vec<u64>,
}

fn answer() -> Answer {
    let items = (0..QUEUE_ROWS as u64)
        .map(|id| QueueItem {
            id,
            name: format!("Example.Distribution.{id}.x86_64.Install.Image"),
            display_title: format!("Example Distribution {id} \"nightly\" \u{e9}dition"),
            state: if id.is_multiple_of(10) {
                State::Downloading
            } else {
                State::Queued
            },
            error: None,
            progress_percent: id as f64 * 0.073,
            total_bytes: 4_812_345_678 + id * 7_919,
            downloaded_bytes: id * 104_729,
            failed_bytes: 0,
            health: 1_000,
            has_password: false,
            category: Some("images".into()),
            attributes: vec![Attribute {
                key: "client_request_id".into(),
                value: format!("{id:032x}"),
            }],
            created_at: "2026-12-24T10:15:30.123Z".into(),
        })
        .collect();
    Answer {
        data: BTreeMap::from([("queueItems".into(), items)]),
    }
}

fn settings() -> Settings {
    Settings {
        data_dir: "/config".into(),
        intermediate_dir: Some("/downloads/intermediate".into()),
        complete_dir: Some("/downloads/complete".into()),
        max_download_speed: Some(125_000_000),
        ratio_goal: Some(2.5),
        servers: (0..6)
            .map(|id| Server {
                id,
                host: format!("news{id}.example.invalid"),
                port: 563,
                tls: true,
                connections: 50,
                active: true,
                priority: id,
                retention_days: Some(5_000),
            })
            .collect(),
        categories: (0..12)
            .map(|id| Category {
                name: format!("category-{id}"),
                dest_dir: Some(format!("/downloads/complete/category-{id}")),
                aliases: "one,two,three".into(),
            })
            .collect(),
    }
}

fn offer() -> Offer {
    let candidates = (0..12)
        .map(|n| {
            format!(
                "a=candidate:{n} 1 udp 2130706431 192.0.2.{n} 5{n:04} typ host generation 0\r\n"
            )
        })
        .collect::<String>();
    Offer {
        action: "announce".into(),
        info_hash: "\u{12}\u{f3}\u{9a}abcdefghijklmnop\u{ff}".into(),
        peer_id: "-WV0182-abcdefghijkl".into(),
        offer_id: "0123456789abcdefghij".into(),
        offer: Description {
            kind: "offer".into(),
            sdp: format!(
                "v=0\r\no=- 46117317 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
                 a=group:BUNDLE 0\r\nm=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n{candidates}"
            ),
        },
    }
}

fn listing() -> String {
    let entries = (0..60)
        .map(|n| {
            let files = (0..12)
                .map(|f| {
                    format!(
                        r#"{{"filename":"tool1.{n}.{f}-linux-amd64.tar.gz","os":"linux","arch":"amd64","version":"1.{n}","sha256":"{:064x}","size":{},"kind":"archive"}}"#,
                        n * 1_000 + f,
                        60_000_000 + f
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            format!(
                r#"{{"version":"1.{n}","stable":true,"notes":{{"url":"https://example.invalid/{n}","tags":["a","b"]}},"files":[{files}]}}"#
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("[{entries}]")
}

fn record() -> Record {
    Record {
        timestamp: "2026-12-24T10:15:30.123456Z".into(),
        level: "INFO".into(),
        target: "weaver_server_pipeline::pipeline::download".into(),
        fields: BTreeMap::from([
            ("message".into(), "article decoded".into()),
            ("job_id".into(), "10452".into()),
            ("server".into(), "2".into()),
        ]),
    }
}

// One slot of the SABnzbd queue answer, as the facade builds it.
macro_rules! slot {
    ($json:path, $item:expr, $index:expr) => {{
        use $json as json;
        let item = $item;
        json!({
            "index": $index,
            "nzo_id": format!("SABnzbd_nzo_{}", item.id),
            "unpackopts": "3",
            "priority": "Normal",
            "script": "None",
            "filename": item.name.as_str(),
            "labels": [],
            "password": "",
            "cat": "images",
            "mbleft": "4589.41",
            "mb": "4589.41",
            "size": "4.5 GB",
            "sizeleft": "4.5 GB",
            "percentage": "0",
            "mbmissing": "0.00",
            "direct_unpack": null,
            "status": "Queued",
            "timeleft": "0:12:31",
            "avg_age": "-",
            "time_added": 1_798_000_000_i64,
        })
    }};
}

#[derive(Serialize, Deserialize)]
struct Subject {
    set_name: String,
    member: String,
    volume_index: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct Removal {
    delete_files: bool,
    file_delete_authorized: bool,
    keep_duplicate_identity: bool,
}

// A finished job's kept summary: nested rows of counts and short names.
#[derive(Serialize, Deserialize)]
struct Summary {
    seconds: u64,
    servers: Vec<ServerShare>,
    phases: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    oldest_post: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct ServerShare {
    id: u32,
    name: String,
    articles: u64,
    bytes: u64,
    missing: u32,
}

fn summary() -> Summary {
    Summary {
        seconds: 1_834,
        servers: (0..4)
            .map(|id| ServerShare {
                id,
                name: format!("news{id}.example.invalid"),
                articles: 6_120 + u64::from(id),
                bytes: 4_812_345_678,
                missing: id,
            })
            .collect(),
        phases: [
            "downloading",
            "verifying",
            "repairing",
            "extracting",
            "moving",
        ]
        .iter()
        .zip(1_u64..)
        .map(|(phase, took)| ((*phase).to_owned(), took * 1_731))
        .collect(),
        oldest_post: Some(1_798_000_000),
    }
}

// One torrent of the qBittorrent facade's list.
macro_rules! torrent {
    ($json:path, $index:expr) => {{
        use $json as json;
        let index: u64 = $index;
        json!({
            "added_on": 1_798_000_000_i64 + index as i64,
            "amount_left": index * 7_919,
            "auto_tmm": false,
            "availability": -1.0,
            "category": "images",
            "completed": 4_812_345_678_u64,
            "content_path": format!("/downloads/complete/Example.Distribution.{index}"),
            "dl_limit": -1,
            "dlspeed": 0,
            "eta": 8_640_000,
            "force_start": false,
            "hash": format!("{index:040x}"),
            "magnet_uri": format!("magnet:?xt=urn:btih:{index:040x}&dn=Example.Distribution"),
            "name": format!("Example.Distribution.{index}.x86_64.Install.Image"),
            "num_complete": 12,
            "num_seeds": 3,
            "priority": 0,
            "progress": 0.5,
            "ratio": 1.25,
            "save_path": "/downloads/complete",
            "seq_dl": false,
            "size": 4_812_345_678_u64,
            "state": "stalledUP",
            "tags": "",
            "total_size": 4_812_345_678_u64,
            "tracker": "https://tracker.example.invalid/announce",
            "uploaded": index * 104_729,
            "upspeed": 0,
        })
    }};
}

// NZBGet's status answer: counters, and little else.
macro_rules! status {
    ($json:path) => {{
        use $json as json;
        json!({
            "version": "1.1",
            "id": 7,
            "result": {
                "RemainingSizeLo": 517_378_382_u64,
                "RemainingSizeHi": 1,
                "RemainingSizeMB": 4_589,
                "ForcedSizeLo": 0,
                "ForcedSizeHi": 0,
                "ForcedSizeMB": 0,
                "DownloadedSizeLo": 804_329,
                "DownloadedSizeHi": 3,
                "DownloadedSizeMB": 12_288,
                "ArticleCacheMB": 120,
                "DownloadRate": 125_000_000,
                "AverageDownloadRate": 98_000_000,
                "DownloadLimit": 0,
                "ThreadCount": 42,
                "PostJobCount": 1,
                "UrlCount": 0,
                "UpTimeSec": 86_400,
                "DownloadTimeSec": 3_600,
                "ServerPaused": false,
                "DownloadPaused": false,
                "ServerStandBy": false,
                "PostPaused": false,
                "ScanPaused": false,
                "QuotaReached": false,
                "FreeDiskSpaceLo": 2_147_483_648_u64,
                "FreeDiskSpaceHi": 233,
                "FreeDiskSpaceMB": 956_416,
                "ServerTime": 1_798_000_000,
                "ResumeTime": 0,
                "NewsServers": [
                    { "ID": 1, "Active": true },
                    { "ID": 2, "Active": false },
                ],
            },
        })
    }};
}

// The page's own small answer to a sign-in.
macro_rules! signed_in {
    ($json:path) => {{
        use $json as json;
        json!({ "ok": true, "csrfToken": "0123456789abcdef0123456789abcdef", "remembered": true })
    }};
}

macro_rules! submission {
    ($json:path) => {{
        use $json as json;
        json!({
            "query": "mutation Add($input: SubmitInput!) { submit(input: $input) { accepted } }",
            "variables": { "input": { "filename": "example.nzb", "category": "images" } },
        })
    }};
}

macro_rules! typed_rows {
    ($rows:expr, $name:literal, $kind:ty, $text:expr) => {{
        let text: String = $text;
        let held: $kind = serde_json::from_str(&text).unwrap();
        $rows.row(
            concat!($name, "/parse"),
            || serde_json::from_slice::<$kind>(black_box(text.as_bytes())).unwrap(),
            || weaver_json::from_slice::<$kind>(black_box(text.as_bytes())).unwrap(),
        );
        write_row!($rows, $name, &held);
    }};
}

macro_rules! write_row {
    ($rows:expr, $name:literal, $held:expr) => {{
        let held = $held;
        $rows.row(
            concat!($name, "/write"),
            || serde_json::to_vec(black_box(held)).unwrap(),
            || weaver_json::to_vec(black_box(held)).unwrap(),
        );
    }};
}

// Written as text, as a column takes it.
macro_rules! text_row {
    ($rows:expr, $name:literal, $held:expr) => {{
        let held = $held;
        write_row!($rows, $name, held);
        $rows.row(
            concat!($name, "/write_text"),
            || serde_json::to_string(black_box(held)).unwrap(),
            || weaver_json::to_string(black_box(held)).unwrap(),
        );
    }};
}

// A document built in place and written, as a handler answers.
macro_rules! built_row {
    ($rows:expr, $name:literal, $document:ident) => {
        $rows.row(
            concat!($name, "/json_and_write"),
            || serde_json::to_vec(&$document!(serde_json::json)).unwrap(),
            || weaver_json::to_vec(&$document!(weaver_json::json)).unwrap(),
        );
    };
}

macro_rules! value_rows {
    ($rows:expr, $name:literal, $text:expr) => {{
        let text: String = $text;
        let held: serde_json::Value = serde_json::from_str(&text).unwrap();
        let module_held: weaver_json::Value = weaver_json::from_str(&text).unwrap();
        $rows.row(
            concat!($name, "/parse"),
            || serde_json::from_slice::<serde_json::Value>(black_box(text.as_bytes())).unwrap(),
            || weaver_json::from_slice::<weaver_json::Value>(black_box(text.as_bytes())).unwrap(),
        );
        $rows.row(
            concat!($name, "/write"),
            || serde_json::to_vec(black_box(&held)).unwrap(),
            || weaver_json::to_vec(black_box(&module_held)).unwrap(),
        );
        $rows.row(
            concat!($name, "/write_pretty"),
            || serde_json::to_vec_pretty(black_box(&held)).unwrap(),
            || weaver_json::to_vec_pretty(black_box(&module_held)).unwrap(),
        );
        $rows.row(
            concat!($name, "/parse_and_write"),
            || {
                let read: serde_json::Value =
                    serde_json::from_slice(black_box(text.as_bytes())).unwrap();
                serde_json::to_vec(&read).unwrap()
            },
            || {
                let read: weaver_json::Value =
                    weaver_json::from_slice(black_box(text.as_bytes())).unwrap();
                weaver_json::to_vec(&read).unwrap()
            },
        );
    }};
}

fn typed(rows: &Rows) {
    typed_rows!(
        rows,
        "graphql_answer",
        Answer,
        serde_json::to_string(&answer()).unwrap()
    );
    typed_rows!(
        rows,
        "settings",
        Settings,
        serde_json::to_string(&settings()).unwrap()
    );
    typed_rows!(
        rows,
        "tracker_offer",
        Offer,
        serde_json::to_string(&offer()).unwrap()
    );
    typed_rows!(rows, "release_listing", Vec<Release>, listing());
    let record = record();
    typed_rows!(
        rows,
        "log_record",
        Record,
        serde_json::to_string(&record).unwrap()
    );
    let (old, new) = (RefCell::new(Vec::new()), RefCell::new(Vec::new()));
    rows.row(
        "log_record/append",
        || {
            let mut line = old.borrow_mut();
            line.clear();
            serde_json::to_writer(&mut *line, black_box(&record)).unwrap();
            line.len()
        },
        || {
            let mut line = new.borrow_mut();
            line.clear();
            weaver_json::append(&mut line, black_box(&record)).unwrap();
            line.len()
        },
    );
    typed_rows!(
        rows,
        "rpc_request",
        Rpc,
        r#"{"id":7,"method":"status","params":[1,2]}"#.to_string()
    );
}

// What the store keeps in a column.
fn stored(rows: &Rows) {
    text_row!(
        rows,
        "event_subject",
        &Subject {
            set_name: "Example.Distribution".into(),
            member: "Example.Distribution.part07.rar".into(),
            volume_index: Some(6),
        }
    );
    text_row!(
        rows,
        "history_payload",
        &Removal {
            delete_files: true,
            file_delete_authorized: true,
            keep_duplicate_identity: false,
        }
    );
    text_row!(rows, "history_summary", &summary());
    text_row!(
        rows,
        "string_list",
        &["192.0.2.0/24", "198.51.100.0/24", "2001:db8::/32"]
            .map(String::from)
            .to_vec()
    );
    text_row!(
        rows,
        "string_pairs",
        &[
            (
                "client_request_id".to_owned(),
                "0123456789abcdef".to_owned()
            ),
            ("source".to_owned(), "watch folder".to_owned()),
        ]
        .to_vec()
    );
    text_row!(rows, "one_string", "/weaver/base \"path\"");
}

fn values(rows: &Rows) {
    let Answer { data } = answer();
    let items = &data["queueItems"];
    let slots: Vec<serde_json::Value> = items
        .iter()
        .enumerate()
        .map(|(index, item)| slot!(serde_json::json, item, index))
        .collect();
    let text = serde_json::to_string(&slots).unwrap();

    rows.row(
        "facade_queue/json",
        || {
            for (index, item) in items.iter().enumerate() {
                black_box(slot!(serde_json::json, item, index));
            }
        },
        || {
            for (index, item) in items.iter().enumerate() {
                black_box(slot!(weaver_json::json, item, index));
            }
        },
    );
    let (old, new) = (RefCell::new(Vec::new()), RefCell::new(Vec::new()));
    rows.row(
        "facade_queue/json_and_append",
        || {
            let mut out = old.borrow_mut();
            out.clear();
            for (index, item) in items.iter().enumerate() {
                serde_json::to_writer(&mut *out, &slot!(serde_json::json, item, index)).unwrap();
            }
            out.len()
        },
        || {
            let mut out = new.borrow_mut();
            out.clear();
            for (index, item) in items.iter().enumerate() {
                weaver_json::append(&mut out, &slot!(weaver_json::json, item, index)).unwrap();
            }
            out.len()
        },
    );
    rows.row(
        "facade_torrents/json_and_write",
        || {
            let list: Vec<_> = (0..200).map(|n| torrent!(serde_json::json, n)).collect();
            serde_json::to_vec(&list).unwrap()
        },
        || {
            let list: Vec<_> = (0..200).map(|n| torrent!(weaver_json::json, n)).collect();
            weaver_json::to_vec(&list).unwrap()
        },
    );
    built_row!(rows, "facade_status", status);
    built_row!(rows, "small_answer", signed_in);
    built_row!(rows, "graphql_body", submission);

    value_rows!(rows, "facade_queue_value", text);
    value_rows!(
        rows,
        "settings_value",
        serde_json::to_string(&settings()).unwrap()
    );
}

#[derive(Clone, SimpleObject)]
struct QueueRow {
    id: u64,
    name: String,
    state: String,
    progress_percent: f64,
    total_bytes: u64,
    downloaded_bytes: u64,
    category: Option<String>,
    created_at: String,
}

struct Query {
    rows: Vec<QueueRow>,
}

#[Object]
impl Query {
    async fn queue_items(&self, first: usize) -> Vec<QueueRow> {
        self.rows.iter().take(first).cloned().collect()
    }
}

// The bytes of a request to the bytes of its answer, as the HTTP handler and
// the socket carry them, and the two halves on their own.
fn graphql(rows: &Rows) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let items = answer().data["queueItems"]
        .iter()
        .map(|item| QueueRow {
            id: item.id,
            name: item.name.clone(),
            state: "QUEUED".into(),
            progress_percent: item.progress_percent,
            total_bytes: item.total_bytes,
            downloaded_bytes: item.downloaded_bytes,
            category: item.category.clone(),
            created_at: item.created_at.clone(),
        })
        .collect();
    let schema = Schema::new(Query { rows: items }, EmptyMutation, EmptySubscription).unwrap();
    let request = r#"{"operationName":"Queue","query":"query Queue($first: Int!) { queueItems(first: $first) { id name state progressPercent totalBytes downloadedBytes category createdAt } }","variables":{"first":100}}"#;
    let held = runtime.block_on(schema.execute_batch(serde_json::from_str(request).unwrap()));
    assert!(held.is_ok());

    rows.row(
        "graphql_transport/request",
        || serde_json::from_slice::<BatchRequest>(black_box(request.as_bytes())).unwrap(),
        || weaver_json::from_slice::<BatchRequest>(black_box(request.as_bytes())).unwrap(),
    );
    rows.row(
        "graphql_transport/response",
        || serde_json::to_vec(black_box(&held)).unwrap(),
        || weaver_json::to_vec(black_box(&held)).unwrap(),
    );
    let refused = runtime.block_on(
        schema.execute_batch(serde_json::from_str(r#"{"query":"{ missing }"}"#).unwrap()),
    );
    rows.row(
        "graphql_transport/refusal",
        || serde_json::to_vec(black_box(&refused)).unwrap(),
        || weaver_json::to_vec(black_box(&refused)).unwrap(),
    );
    rows.row(
        "graphql_transport/round_trip",
        || {
            let request = serde_json::from_slice(black_box(request.as_bytes())).unwrap();
            serde_json::to_vec(&runtime.block_on(schema.execute_batch(request))).unwrap()
        },
        || {
            let request = weaver_json::from_slice(black_box(request.as_bytes())).unwrap();
            weaver_json::to_vec(&runtime.block_on(schema.execute_batch(request))).unwrap()
        },
    );
}

// A settings value written as text, bound, read back from SQLite and parsed.
fn column(rows: &Rows) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let connection = RefCell::new(
        runtime
            .block_on(SqliteConnection::connect("sqlite::memory:"))
            .unwrap(),
    );
    let through = |text: String| -> String {
        runtime
            .block_on(
                sqlx::query_scalar("SELECT ?1")
                    .bind(text)
                    .fetch_one(&mut *connection.borrow_mut()),
            )
            .unwrap()
    };
    let held = settings();
    rows.row(
        "database_column/round_trip",
        || {
            let read = through(serde_json::to_string(black_box(&held)).unwrap());
            serde_json::from_str::<Settings>(&read).unwrap()
        },
        || {
            let read = through(weaver_json::to_string(black_box(&held)).unwrap());
            weaver_json::from_str::<Settings>(&read).unwrap()
        },
    );
}

fn main() {
    let rows = Rows::from_args();
    typed(&rows);
    stored(&rows);
    values(&rows);
    graphql(&rows);
    column(&rows);
}
