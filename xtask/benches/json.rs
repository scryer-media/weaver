// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Times `serde_json` against `weaver-json` over the JSON Weaver reads and
//! writes: a facade queue answer, a GraphQL answer, a settings value, a
//! WebSocket tracker offer, a release listing, a log record, a small RPC
//! request, a GraphQL request answered through a schema, and a JSON column
//! bound and read back through SQLite.
//!
//! `cargo bench --locked -p xtask --bench json`

use std::collections::BTreeMap;
use std::hint::black_box;

use async_graphql::{BatchRequest, EmptyMutation, EmptySubscription, Object, Schema, SimpleObject};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection};

const QUEUE_ROWS: usize = 1_000;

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

macro_rules! typed_rows {
    ($criterion:expr, $name:literal, $kind:ty, $text:expr) => {{
        let text: String = $text;
        let held: $kind = serde_json::from_str(&text).unwrap();
        let mut group = $criterion.benchmark_group($name);
        group.throughput(Throughput::Bytes(text.len() as u64));
        group.bench_function("parse/serde_json", |b| {
            b.iter(|| serde_json::from_slice::<$kind>(black_box(text.as_bytes())).unwrap())
        });
        group.bench_function("parse/weaver_json", |b| {
            b.iter(|| weaver_json::from_slice::<$kind>(black_box(text.as_bytes())).unwrap())
        });
        group.bench_function("write/serde_json", |b| {
            b.iter(|| serde_json::to_vec(black_box(&held)).unwrap())
        });
        group.bench_function("write/weaver_json", |b| {
            b.iter(|| weaver_json::to_vec(black_box(&held)).unwrap())
        });
        group.finish();
    }};
}

macro_rules! value_rows {
    ($criterion:expr, $name:literal, $text:expr) => {{
        let text: String = $text;
        let held: serde_json::Value = serde_json::from_str(&text).unwrap();
        let module_held: weaver_json::Value = weaver_json::from_str(&text).unwrap();
        let mut group = $criterion.benchmark_group($name);
        group.throughput(Throughput::Bytes(text.len() as u64));
        group.bench_function("parse/serde_json", |b| {
            b.iter(|| {
                serde_json::from_slice::<serde_json::Value>(black_box(text.as_bytes())).unwrap()
            })
        });
        group.bench_function("parse/weaver_json", |b| {
            b.iter(|| {
                weaver_json::from_slice::<weaver_json::Value>(black_box(text.as_bytes())).unwrap()
            })
        });
        group.bench_function("write/serde_json", |b| {
            b.iter(|| serde_json::to_vec(black_box(&held)).unwrap())
        });
        group.bench_function("write/weaver_json", |b| {
            b.iter(|| weaver_json::to_vec(black_box(&module_held)).unwrap())
        });
        group.bench_function("parse_and_write/serde_json", |b| {
            b.iter(|| {
                let read: serde_json::Value =
                    serde_json::from_slice(black_box(text.as_bytes())).unwrap();
                serde_json::to_vec(&read).unwrap()
            })
        });
        group.bench_function("parse_and_write/weaver_json", |b| {
            b.iter(|| {
                let read: weaver_json::Value =
                    weaver_json::from_slice(black_box(text.as_bytes())).unwrap();
                weaver_json::to_vec(&read).unwrap()
            })
        });
        group.finish();
    }};
}

fn typed(criterion: &mut Criterion) {
    typed_rows!(
        criterion,
        "graphql_answer",
        Answer,
        serde_json::to_string(&answer()).unwrap()
    );
    typed_rows!(
        criterion,
        "settings",
        Settings,
        serde_json::to_string(&settings()).unwrap()
    );
    typed_rows!(
        criterion,
        "tracker_offer",
        Offer,
        serde_json::to_string(&offer()).unwrap()
    );
    typed_rows!(criterion, "release_listing", Vec<Release>, listing());
    typed_rows!(
        criterion,
        "log_record",
        Record,
        serde_json::to_string(&record()).unwrap()
    );
    typed_rows!(
        criterion,
        "rpc_request",
        Rpc,
        r#"{"id":7,"method":"status","params":[1,2]}"#.to_string()
    );
}

fn values(criterion: &mut Criterion) {
    let Answer { data } = answer();
    let items = &data["queueItems"];
    let slots: Vec<serde_json::Value> = items
        .iter()
        .enumerate()
        .map(|(index, item)| slot!(serde_json::json, item, index))
        .collect();
    let text = serde_json::to_string(&slots).unwrap();

    let mut group = criterion.benchmark_group("facade_queue_build");
    group.throughput(Throughput::Elements(QUEUE_ROWS as u64));
    group.bench_function("json/serde_json", |b| {
        b.iter(|| {
            for (index, item) in items.iter().enumerate() {
                black_box(slot!(serde_json::json, item, index));
            }
        })
    });
    group.bench_function("json/weaver_json", |b| {
        b.iter(|| {
            for (index, item) in items.iter().enumerate() {
                black_box(slot!(weaver_json::json, item, index));
            }
        })
    });
    group.bench_function("json_and_write/serde_json", |b| {
        let mut out = Vec::new();
        b.iter(|| {
            out.clear();
            for (index, item) in items.iter().enumerate() {
                serde_json::to_writer(&mut out, &slot!(serde_json::json, item, index)).unwrap();
            }
            black_box(out.len())
        })
    });
    group.bench_function("json_and_write/weaver_json", |b| {
        let mut out = Vec::new();
        b.iter(|| {
            out.clear();
            for (index, item) in items.iter().enumerate() {
                weaver_json::to_writer(&mut out, &slot!(weaver_json::json, item, index)).unwrap();
            }
            black_box(out.len())
        })
    });
    group.bench_function("json_and_append/serde_json", |b| {
        let mut out = Vec::new();
        b.iter(|| {
            out.clear();
            for (index, item) in items.iter().enumerate() {
                serde_json::to_writer(&mut out, &slot!(serde_json::json, item, index)).unwrap();
            }
            black_box(out.len())
        })
    });
    group.bench_function("json_and_append/weaver_json", |b| {
        let mut out = Vec::new();
        b.iter(|| {
            out.clear();
            for (index, item) in items.iter().enumerate() {
                weaver_json::append(&mut out, &slot!(weaver_json::json, item, index)).unwrap();
            }
            black_box(out.len())
        })
    });
    group.finish();

    value_rows!(criterion, "facade_queue_value", text);
    value_rows!(
        criterion,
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
fn graphql(criterion: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let rows = answer().data["queueItems"]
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
    let schema = Schema::new(Query { rows }, EmptyMutation, EmptySubscription);
    let request = r#"{"operationName":"Queue","query":"query Queue($first: Int!) { queueItems(first: $first) { id name state progressPercent totalBytes downloadedBytes category createdAt } }","variables":{"first":100}}"#;
    let held = runtime.block_on(schema.execute_batch(serde_json::from_str(request).unwrap()));
    assert!(held.is_ok());

    let mut group = criterion.benchmark_group("graphql_transport");
    group.bench_function("request/serde_json", |b| {
        b.iter(|| serde_json::from_slice::<BatchRequest>(black_box(request.as_bytes())).unwrap())
    });
    group.bench_function("request/weaver_json", |b| {
        b.iter(|| weaver_json::from_slice::<BatchRequest>(black_box(request.as_bytes())).unwrap())
    });
    group.bench_function("response/serde_json", |b| {
        b.iter(|| serde_json::to_vec(black_box(&held)).unwrap())
    });
    group.bench_function("response/weaver_json", |b| {
        b.iter(|| weaver_json::to_vec(black_box(&held)).unwrap())
    });
    group.bench_function("round_trip/serde_json", |b| {
        b.iter(|| {
            let request = serde_json::from_slice(black_box(request.as_bytes())).unwrap();
            serde_json::to_vec(&runtime.block_on(schema.execute_batch(request))).unwrap()
        })
    });
    group.bench_function("round_trip/weaver_json", |b| {
        b.iter(|| {
            let request = weaver_json::from_slice(black_box(request.as_bytes())).unwrap();
            weaver_json::to_vec(&runtime.block_on(schema.execute_batch(request))).unwrap()
        })
    });
    group.finish();
}

// A settings value written as text, bound, read back from SQLite and parsed.
fn column(criterion: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut connection = runtime
        .block_on(SqliteConnection::connect("sqlite::memory:"))
        .unwrap();
    let held = settings();
    let mut group = criterion.benchmark_group("database_column");
    group.bench_function("round_trip/serde_json", |b| {
        b.iter(|| {
            let text = serde_json::to_string(black_box(&held)).unwrap();
            let read: String = runtime
                .block_on(
                    sqlx::query_scalar("SELECT ?1")
                        .bind(text)
                        .fetch_one(&mut connection),
                )
                .unwrap();
            serde_json::from_str::<Settings>(&read).unwrap()
        })
    });
    group.bench_function("round_trip/weaver_json", |b| {
        b.iter(|| {
            let text = weaver_json::to_string(black_box(&held)).unwrap();
            let read: String = runtime
                .block_on(
                    sqlx::query_scalar("SELECT ?1")
                        .bind(text)
                        .fetch_one(&mut connection),
                )
                .unwrap();
            weaver_json::from_str::<Settings>(&read).unwrap()
        })
    });
    group.finish();
}

criterion_group!(benches, typed, values, graphql, column);
criterion_main!(benches);
