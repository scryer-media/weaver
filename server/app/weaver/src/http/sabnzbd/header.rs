// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The figures the queue and the full status both begin with.

use serde_json::{Map, Value, json};
use weaver_server_core::operations::{Capacity, CapacityReader};

use super::SabnzbdFacadeContext;
use super::format::{gib, now_secs, to_units};

pub(super) struct Header {
    pub(super) fields: Map<String, Value>,
    // Nothing is downloaded, by a pause or by a limit of nothing.
    pub(super) paused: bool,
    // Bytes a second.
    pub(super) speed: u64,
}

// Free and total bytes, 0 before the first reading.
fn space(reader: &CapacityReader) -> (u64, u64) {
    let capacity = reader.current();
    let total = match &capacity {
        Capacity::Known(reading) => reading.total_bytes,
        Capacity::Unknown => 0,
    };
    (capacity.best_available_bytes().unwrap_or(0), total)
}

// Minutes and seconds until a timed pause ends, 0 with none.
fn pause_left(resume_at: u64) -> String {
    match resume_at.saturating_sub(now_secs()) {
        0 => "0".to_string(),
        secs => format!("{}:{:02}", secs / 60, secs % 60),
    }
}

pub(super) async fn header(ctx: &SabnzbdFacadeContext) -> Header {
    let metrics = ctx.handle.get_metrics();
    let limit = ctx.config.read().await.bandwidth.download_bps;
    // Weaver's limit of 0 lets nothing through, where SABnzbd's is no limit,
    // so a stop reads as a pause.
    let paused = ctx.handle.is_globally_paused()
        || limit == Some(0)
        || ctx.handle.get_download_block().speed_limit_in_force == Some(0);
    let cached = metrics
        .decode_pending_bytes
        .saturating_add(metrics.decode_active_bytes)
        .saturating_add(metrics.write_buffered_bytes);
    let (download_free, download_total) = space(&ctx.download_capacity);
    let (complete_free, complete_total) = space(&ctx.complete_capacity);
    let fields = [
        ("version", json!(ctx.api.version())),
        ("paused", json!(paused)),
        (
            "pause_int",
            json!(pause_left(ctx.scheduled_resume.resume_at().await)),
        ),
        ("paused_all", json!(false)),
        ("diskspace1", json!(gib(download_free))),
        ("diskspace2", json!(gib(complete_free))),
        ("diskspace1_norm", json!(to_units(download_free, ""))),
        ("diskspace2_norm", json!(to_units(complete_free, ""))),
        ("diskspacetotal1", json!(gib(download_total))),
        ("diskspacetotal2", json!(gib(complete_total))),
        ("speedlimit", json!("100")),
        ("speedlimit_abs", json!(limit.unwrap_or(0).to_string())),
        ("have_warnings", json!("0")),
        ("finishaction", Value::Null),
        ("quota", json!(to_units(0, "B"))),
        ("have_quota", json!(false)),
        ("left_quota", json!(to_units(0, "B"))),
        ("cache_art", json!("0")),
        ("cache_size", json!(to_units(cached, "B"))),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value))
    .collect();
    Header {
        fields,
        paused,
        speed: metrics.current_download_speed,
    }
}
