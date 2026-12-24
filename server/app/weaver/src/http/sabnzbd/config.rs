// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `mode=get_config` and the lists drawn from it. The folders and categories
//! are Weaver's; every other setting is SABnzbd's own default, since no
//! setting of Weaver's stands behind it.

use std::collections::HashSet;
use std::path::Path;

use axum::response::Response;
use serde_json::{Map, Value, json};
use weaver_server_core::settings::model::Config;

use super::SabnzbdFacadeContext;
use super::config_defaults::defaults;
use super::priority::Asked;
use super::reply;
use super::request::Params;

// The category of a job that has none.
const NO_CATEGORY: &str = "*";
// The names Arr apps are set to when they are installed, offered while no
// category is set up, as the NZBGet facade offers them.
const UNCONFIGURED: &[&str] = &["tv", "Movies", "Music", "Books", "Prowlarr"];

struct Category {
    name: String,
    folder: String,
}

// Every name a job may be sent under: a client looks for its own category in
// exact case, so a name is listed in lower case too, and each alias that is
// one name.
fn listed(config: &Config) -> Vec<Category> {
    let complete = config.complete_dir();
    let folder = |name: &str| {
        Path::new(&complete)
            .join(name)
            .to_string_lossy()
            .into_owned()
    };
    let mut seen = HashSet::from([NO_CATEGORY.to_string()]);
    let mut listed = Vec::new();
    let mut list = |name: &str, folder: &str| {
        if seen.insert(name.to_string()) {
            listed.push(Category {
                name: name.to_string(),
                folder: folder.to_string(),
            });
        }
    };
    if config.categories.is_empty() {
        for name in UNCONFIGURED {
            list(name, &folder(name));
            list(&name.to_ascii_lowercase(), &folder(name));
        }
    }
    for category in &config.categories {
        let folder = match category.dest_dir.as_deref() {
            Some(set) if !set.is_empty() => set.to_string(),
            _ => folder(&category.name),
        };
        list(&category.name, &folder);
        list(&category.name.to_ascii_lowercase(), &folder);
        for alias in category.aliases.split(',').map(str::trim) {
            if !alias.is_empty() && !alias.contains(['*', '?']) {
                list(alias, &folder);
            }
        }
    }
    listed
}

fn category(order: usize, name: &str, script: &str, folder: &str) -> Value {
    json!({
        "name": name,
        "order": order,
        "pp": "",
        "script": script,
        "dir": folder,
        "newzbin": "",
        "priority": Asked::DEFAULT_NUMBER,
    })
}

fn categories_section(config: &Config) -> Value {
    std::iter::once(category(0, NO_CATEGORY, "None", ""))
        .chain(
            listed(config)
                .iter()
                .enumerate()
                .map(|(at, kept)| category(at + 1, &kept.name, "Default", &kept.folder)),
        )
        .collect()
}

fn sections(config: &Config) -> Map<String, Value> {
    let mut sections = defaults().clone();
    if let Some(Value::Object(misc)) = sections.get_mut("misc") {
        misc.insert("complete_dir".into(), json!(config.complete_dir()));
        misc.insert("download_dir".into(), json!(config.intermediate_dir()));
    }
    sections.insert("categories".into(), categories_section(config));
    // A list, always empty: no server is shown, so none of its login is.
    for section in ["servers", "rss", "sorters", "indexers"] {
        sections.insert(section.into(), json!([]));
    }
    sections
}

// One section, and one setting or named entry of it, when they are asked for.
fn narrowed(mut sections: Map<String, Value>, section: &str, keyword: Option<&str>) -> Value {
    let Some(found) = sections.remove(section) else {
        return json!({});
    };
    let found = match (found, keyword) {
        (found, None) => Some(found),
        (Value::Array(mut entries), Some(keyword)) => {
            entries.retain(|entry| entry["name"] == keyword);
            (!entries.is_empty()).then_some(Value::Array(entries))
        }
        (Value::Object(mut settings), Some(keyword)) => settings
            .remove(keyword)
            .map(|value| json!({ keyword: value })),
        (_, Some(_)) => None,
    };
    found.map_or_else(|| json!({}), |found| json!({ section: found }))
}

pub(super) async fn get(ctx: &SabnzbdFacadeContext, params: &Params) -> Response {
    let sections = sections(&*ctx.config.read().await);
    let config = match params.filled("section") {
        Some(section) => narrowed(sections, section, params.filled("keyword")),
        None => Value::Object(sections),
    };
    reply::data(json!({ "config": config }))
}

pub(super) async fn categories(ctx: &SabnzbdFacadeContext) -> Response {
    let listed = listed(&*ctx.config.read().await);
    let names: Vec<_> = std::iter::once(NO_CATEGORY)
        .chain(listed.iter().map(|category| category.name.as_str()))
        .collect();
    reply::data(json!({ "categories": names }))
}
