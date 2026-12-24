// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `mode=queue`: the jobs not yet past their download, a page at a time.

use axum::body::Body;
use axum::http::header as http_header;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};
use weaver_server_core::pipeline::queue::QueueInner;
use weaver_server_core::{JobId, JobInfo, Protocol};

use super::SabnzbdFacadeContext;
use super::filter::{Filter, shown_name};
use super::format::{kib, mib, percent_done, time_left, to_units};
use super::header::{Header, header};
use super::priority::Priority;
use super::request::Params;
use super::status::{Place, Waiting, place_of_job, place_of_view};
use super::{ids, reply};
use crate::http::facade_shared::reported_category;

// Rows copied from the queue under one hold of its lock.
const CHUNK: usize = 256;

struct Asked {
    filter: Filter,
    // The numbers of the levels asked for.
    priorities: Option<Vec<i64>>,
    statuses: Option<Vec<Waiting>>,
    start: usize,
    // No limit when 0.
    limit: usize,
}

impl Asked {
    async fn of(ctx: &SabnzbdFacadeContext, params: &Params) -> Self {
        Self {
            filter: Filter::of(params, &ctx.config).await,
            priorities: params.filled("priority").map(|numbers| {
                ids::comma_list(numbers)
                    .filter_map(|number| number.parse().ok())
                    .collect()
            }),
            statuses: params.filled("status").map(|words| {
                ids::comma_list(words)
                    .filter_map(Waiting::of_word)
                    .collect()
            }),
            start: params.count("start"),
            limit: params.count("limit"),
        }
    }

    fn takes(&self, job: &JobInfo, status: Waiting) -> bool {
        self.statuses
            .as_ref()
            .is_none_or(|wanted| wanted.contains(&status))
            && self
                .priorities
                .as_ref()
                .is_none_or(|wanted| wanted.contains(&Priority::of_job(&job.metadata).number()))
            && self.filter.takes(job)
    }

    fn on_page(&self, place: usize) -> bool {
        place >= self.start && (self.limit == 0 || place - self.start < self.limit)
    }
}

// What one pass over the queue finds.
#[derive(Default)]
struct Listing {
    total_bytes: u64,
    left_bytes: u64,
    // What is left of the jobs before the page.
    left_before: u64,
    // The jobs counted in the sums.
    counted: usize,
    matched: usize,
    page: Vec<JobId>,
    // The first rows of the page, copied in the same pass.
    first: Vec<JobInfo>,
}

fn left_of(job: &JobInfo) -> u64 {
    job.remaining_bytes.min(job.wanted_bytes)
}

fn listing(inner: &QueueInner, asked: &Asked) -> Listing {
    let mut found = Listing::default();
    for row in &inner.jobs {
        let view = row.view(&inner.globals);
        let job = view.job();
        if job.protocol != Protocol::Nzb {
            continue;
        }
        let Place::Queue(status) = place_of_view(&view) else {
            continue;
        };
        if status.counts() {
            found.total_bytes += job.total_bytes;
            found.left_bytes += left_of(job);
            found.counted += 1;
            if found.matched < asked.start {
                found.left_before += left_of(job);
            }
        }
        if !asked.takes(job, status) {
            continue;
        }
        if asked.on_page(found.matched) {
            found.page.push(row.id);
            if found.first.len() < CHUNK {
                found.first.push(view.list_info());
            }
        }
        found.matched += 1;
    }
    found
}

// The jobs of the queue by id, in the order asked, less what is gone.
fn rows(ctx: &SabnzbdFacadeContext, ids: &[JobId]) -> Vec<JobInfo> {
    ctx.queue.read_queue(|inner| {
        ids.iter()
            .filter_map(|id| inner.row(*id))
            .map(|row| row.view(&inner.globals).list_info())
            .collect()
    })
}

// Builds the slots of a page in order: each has its place, and the time left
// for it and everything before it.
struct Slots {
    index: usize,
    running_bytes: u64,
    paused: bool,
    speed: u64,
}

impl Slots {
    // None for a job that left the queue since the page was chosen.
    fn next(&mut self, job: &JobInfo) -> Option<Value> {
        let Place::Queue(status) = place_of_job(job) else {
            return None;
        };
        let left = left_of(job);
        let time = if self.paused || !status.moves() {
            time_left(0, 0)
        } else {
            self.running_bytes += left;
            time_left(self.running_bytes, self.speed)
        };
        let index = self.index;
        self.index += 1;
        let category = reported_category(job.category.as_deref(), &job.metadata);
        Some(json!({
            "index": index,
            "nzo_id": ids::show(job.job_id),
            "unpackopts": "3",
            "priority": Priority::of_job(&job.metadata).shown(),
            "script": "None",
            "filename": shown_name(&job.name, &job.metadata),
            "labels": [],
            "password": "",
            "cat": if category.is_empty() { "*" } else { category.as_str() },
            "mbleft": mib(left),
            "mb": mib(job.total_bytes),
            "size": to_units(job.total_bytes, "B"),
            "sizeleft": to_units(left, "B"),
            "percentage": percent_done(job.total_bytes, left).to_string(),
            "mbmissing": mib(job.failed_bytes),
            "direct_unpack": null,
            "status": status.word(),
            "timeleft": time,
            "avg_age": "-",
            "time_added": (job.created_at_epoch_ms / 1000.0) as i64,
        }))
    }
}

pub(super) async fn list(ctx: &SabnzbdFacadeContext, params: &Params) -> Response {
    let asked = Asked::of(ctx, params).await;
    let Header {
        mut fields,
        paused,
        speed,
    } = header(ctx).await;
    let found = ctx.queue.read_queue(|inner| listing(inner, &asked));
    let status = if paused {
        "Paused"
    } else if speed > 0 {
        "Downloading"
    } else {
        "Idle"
    };
    fields.extend(
        [
            ("kbpersec", json!(kib(speed))),
            ("speed", json!(to_units(speed, ""))),
            ("mbleft", json!(mib(found.left_bytes))),
            ("mb", json!(mib(found.total_bytes))),
            ("sizeleft", json!(to_units(found.left_bytes, "B"))),
            ("size", json!(to_units(found.total_bytes, "B"))),
            ("noofslots_total", json!(found.counted)),
            ("noofslots", json!(found.matched)),
            ("start", json!(asked.start)),
            ("limit", json!(asked.limit)),
            ("finish", json!(asked.start.saturating_add(asked.limit))),
            ("status", json!(status)),
            ("timeleft", json!(time_left(found.left_bytes, speed))),
        ]
        .map(|(name, value)| (name.to_string(), value)),
    );
    let mut slots = Slots {
        index: asked.start,
        running_bytes: found.left_before,
        paused,
        speed,
    };
    if found.page.len() == found.first.len() {
        let page: Vec<_> = found
            .first
            .iter()
            .filter_map(|job| slots.next(job))
            .collect();
        fields.insert("slots".to_string(), Value::Array(page));
        return reply::data(json!({ "queue": fields }));
    }
    stream(ctx, fields, slots, found)
}

// A page longer than one chunk, written as the client reads it. The queue's
// lock is not held while a chunk is written or sent.
fn stream(
    ctx: &SabnzbdFacadeContext,
    fields: Map<String, Value>,
    mut slots: Slots,
    found: Listing,
) -> Response {
    use tokio::io::AsyncWriteExt as _;

    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let ctx = ctx.clone();
    tokio::spawn(async move {
        let mut text = Vec::with_capacity(CHUNK * 1024);
        text.extend_from_slice(br#"{"queue":"#);
        let _ = serde_json::to_writer(&mut text, &fields);
        // The object is left open for its last field.
        text.pop();
        text.extend_from_slice(br#","slots":["#);
        let mut chunk = found.first;
        let mut rest = found.page[chunk.len()..].chunks(CHUNK);
        let mut first = true;
        loop {
            for slot in chunk.iter().filter_map(|job| slots.next(job)) {
                if !first {
                    text.push(b',');
                }
                first = false;
                let _ = serde_json::to_writer(&mut text, &slot);
            }
            // The client went away; nothing is left to send it.
            if writer.write_all(&text).await.is_err() {
                return;
            }
            text.clear();
            let Some(ids) = rest.next() else { break };
            chunk = rows(&ctx, ids);
        }
        let _ = writer.write_all(b"]}}").await;
    });
    (
        [
            (http_header::CONTENT_TYPE, "application/json"),
            (http_header::CACHE_CONTROL, "no-store"),
        ],
        Body::from_stream(tokio_util::io::ReaderStream::new(reader)),
    )
        .into_response()
}
