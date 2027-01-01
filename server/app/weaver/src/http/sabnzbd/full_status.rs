// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `mode=fullstatus`: the header and what SABnzbd's status page shows.

use axum::response::Response;
use weaver_json::{Value, json};

use super::SabnzbdFacadeContext;
use super::format::time_left;
use super::header::header;
use super::reply;
use super::request::Params;

pub(super) async fn get(ctx: &SabnzbdFacadeContext, params: &Params) -> Response {
    let mut fields = header(ctx).await.fields;
    let (download_dir, complete_dir) = {
        let config = ctx.config.read().await;
        (config.intermediate_dir(), config.complete_dir())
    };
    let more = [
        (
            "uptime",
            json!(time_left(ctx.started_at.elapsed().as_secs(), 1)),
        ),
        ("color_scheme", json!("Auto")),
        (
            "confighelpuri",
            json!(format!(
                "https://sabnzbd.org/wiki/configuration/{}/",
                ctx.api.release_line()
            )),
        ),
        ("pid", json!(std::process::id())),
        ("active_lang", json!("en")),
        ("rtl", json!(false)),
        ("my_lcldata", json!("")),
        ("my_home", json!("")),
        ("webdir", json!("")),
        ("url_base", json!("")),
        ("windows", json!(cfg!(windows))),
        ("macos", json!(cfg!(target_os = "macos"))),
        ("power_options", json!(false)),
        ("pp_pause_event", json!(false)),
        ("new_release", Value::Null),
        ("new_rel_url", Value::Null),
        ("logfile", json!("")),
        ("weblogfile", json!("")),
        ("loglevel", json!("1")),
        ("folders", json!([])),
        ("configfn", json!("")),
        ("warnings", json!([])),
        ("delayed_assembler", json!(0)),
        ("loadavg", json!("")),
        ("pystone", json!(0)),
        ("downloaddir", json!(download_dir)),
        ("downloaddirspeed", json!(0)),
        ("completedir", json!(complete_dir)),
        ("completedirspeed", json!(0)),
        ("internetbandwidth", json!(0)),
        ("servers", json!([])),
    ];
    // The connection page of the status looks its answers up on outside
    // hosts; Weaver asks none of them.
    let connection = [
        "active_socks5_proxy",
        "localipv4",
        "publicipv4",
        "ipv6",
        "dnslookup",
    ];
    fields.extend(more.map(|(name, value)| (name.to_string(), value)));
    if !params.flag("skip_dashboard") {
        fields.extend(connection.map(|name| (name.to_string(), Value::Null)));
    }
    reply::data(json!({ "status": fields }))
}
