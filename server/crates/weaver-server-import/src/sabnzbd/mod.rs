// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `sabnzbd.ini` as SABnzbd 5.2 reads it. `config.py` and `cfg.py` below are
//! that release's.

mod ini;
mod keys;
mod schedules;

use std::collections::HashMap;

use self::ini::{IniValue, Section};
use crate::{
    CategoryPriority, CategoryScripts, CertificateCheck, ImportError, ImportPlan, ImportedCategory,
    ImportedServer, MAX_CATEGORIES, MAX_SERVERS, PostProcessing, ScriptTrigger, Secret, SkipReason,
    TlsMode, scripts::ScriptSet, text::filled,
};

/// constants.py L21; a higher one is refused (config.py L864).
const CONFIG_VERSION: i64 = 19;

pub(crate) fn parse(text: &str) -> Result<ImportPlan, ImportError> {
    let root = ini::read(text)?;
    if let Some(found) = root.get("__version__").and_then(number)
        && found > CONFIG_VERSION
    {
        return Err(ImportError::NewerConfigVersion { found });
    }
    let mut plan = ImportPlan::default();
    let mut scripts = ScriptSet::new(false);
    let mut servers = HashMap::new();
    for (key, _) in &root.keys {
        let reason = match key.as_str() {
            "__version__" | "__encoding__" => SkipReason::NoPlanField,
            _ => SkipReason::UnknownKey,
        };
        plan.skip(key, reason);
    }
    // cfg.py L891: which one-time conversions the file has been through.
    let conversion = root
        .section("misc")
        .and_then(|misc| misc.get("config_conversion_version"))
        .and_then(number)
        .unwrap_or(0);
    for section in &root.sections {
        let reason = match section.name.as_str() {
            "misc" => {
                read_misc(section, &mut plan, &mut scripts)?;
                skip_sections(
                    section,
                    section.name.as_str(),
                    SkipReason::UnknownKey,
                    &mut plan,
                );
                continue;
            }
            "servers" => {
                servers = read_servers(section, conversion, &mut plan)?;
                continue;
            }
            "categories" => {
                read_categories(section, &mut plan, &mut scripts)?;
                continue;
            }
            // config.py L650: ConfigRSS.
            "rss" => SkipReason::Rss,
            // cfg.py L639-L796.
            "ncenter" | "acenter" | "ntfosd" | "prowl" | "pushover" | "pushbullet" | "apprise"
            | "nscript" => SkipReason::Notification,
            // cfg.py L405-L407; config.py ConfigSorter and ConfigIndexer.
            "logging" | "sorters" | "indexers" => SkipReason::NoPlanField,
            _ => SkipReason::UnknownKey,
        };
        skip_section(section, section.name.as_str(), reason, &mut plan);
    }
    if let Some(misc) = root.section("misc") {
        schedules::read(misc, &servers, &mut plan)?;
    }
    plan.scripts = scripts.into_scripts();
    Ok(plan)
}

fn skip_section(section: &Section, path: &str, reason: SkipReason, plan: &mut ImportPlan) {
    for (key, _) in &section.keys {
        plan.skip(format!("{path}.{key}"), reason);
    }
    skip_sections(section, path, reason, plan);
}

fn skip_sections(section: &Section, path: &str, reason: SkipReason, plan: &mut ImportPlan) {
    for inner in &section.sections {
        skip_section(inner, &format!("{path}.{}", inner.name), reason, plan);
    }
}

fn read_misc(
    misc: &Section,
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<(), ImportError> {
    let mut bandwidth = 0.0;
    // cfg.py L402.
    let mut percent = 100;
    for (key, value) in &misc.keys {
        let path = format!("misc.{key}");
        let folder = match key.as_str() {
            // cfg.py L460.
            "complete_dir" => &mut plan.folders.complete,
            // cfg.py L451.
            "download_dir" => &mut plan.folders.incomplete,
            // cfg.py L470.
            "script_dir" => &mut plan.folders.scripts,
            // cfg.py L474.
            "dirscan_dir" => &mut plan.folders.watch,
            // cfg.py L434; units as misc.py L606.
            "bandwidth_max" => {
                match string(value).and_then(from_units) {
                    Some(limit) => bandwidth = limit,
                    None => plan.skip(path, SkipReason::UnsupportedValue),
                }
                continue;
            }
            "bandwidth_perc" => {
                match number(value) {
                    Some(value) => percent = value.clamp(0, 100),
                    None => plan.skip(path, SkipReason::UnsupportedValue),
                }
                continue;
            }
            // cfg.py L496; runs before the job enters the queue, newsunpack.py L1749.
            "pre_script" => {
                match string(value) {
                    Some(name) if names_script(name) => {
                        scripts.trigger(name, ScriptTrigger::Scan)?;
                    }
                    Some(_) => {}
                    None => plan.skip(path, SkipReason::UnsupportedValue),
                }
                continue;
            }
            // cfg.py L497; runs when the queue is finished, postproc.py L1200.
            "end_queue_script" => {
                if string(value).is_none_or(names_script) {
                    plan.skip(path, SkipReason::NoMatchingTrigger);
                }
                continue;
            }
            // Read once the servers are known.
            schedules::KEY => continue,
            _ => {
                plan.skip(path, keys::misc_reason(key));
                continue;
            }
        };
        match string(value) {
            // config.py L236: OptionDir strips the ends.
            Some(value) => *folder = filled(value.trim()),
            None => plan.skip(path, SkipReason::UnsupportedValue),
        }
    }
    // downloader.py L495: no limit when either is 0.
    let limit = (bandwidth * percent as f64 / 100.0) as u64;
    plan.limits.download = (limit > 0).then_some(limit);
    Ok(())
}

/// config.py L558-L598: ConfigServer. Gives the place each section's server has
/// in the plan.
fn read_servers(
    servers: &Section,
    conversion: i64,
    plan: &mut ImportPlan,
) -> Result<HashMap<String, usize>, ImportError> {
    let mut places = HashMap::new();
    for (key, _) in &servers.keys {
        plan.skip(format!("servers.{key}"), SkipReason::UnknownKey);
    }
    if servers.sections.len() > MAX_SERVERS {
        return Err(ImportError::TooManyServers);
    }
    for section in &servers.sections {
        let base = format!("servers.{}", section.name);
        let mut server = ImportedServer {
            display_name: String::new(),
            host: String::new(),
            port: 119,
            tls: TlsMode::Off,
            user_name: None,
            password: None,
            connections: 1,
            priority: 0,
            enabled: true,
            retention_days: None,
            optional: false,
        };
        let mut tls = false;
        let mut check = CertificateCheck::Strict;
        let mut skipped = Vec::new();
        for (key, value) in &section.keys {
            let read = match key.as_str() {
                "displayname" => string(value).map(|text| server.display_name = text.to_owned()),
                // Lower-cased by config.py L573.
                "host" => string(value).map(|text| server.host = text.trim().to_lowercase()),
                "port" => number(value)
                    .and_then(|port| u16::try_from(port).ok())
                    .map(|port| server.port = port),
                "username" => string(value).map(|text| server.user_name = filled(text)),
                // OptionPassword, config.py L577.
                "password" => string(value)
                    .and_then(decode_password)
                    .map(|text| server.password = filled(&text).map(Secret::new)),
                "connections" => {
                    number(value).map(|count| server.connections = count.clamp(0, 500) as u32)
                }
                "ssl" => number(value).map(|value| tls = value != 0),
                "ssl_verify" => number(value)
                    .and_then(|level| certificate_check(level, conversion))
                    .map(|level| check = level),
                "enable" => number(value).map(|value| server.enabled = value != 0),
                "optional" => number(value).map(|value| server.optional = value != 0),
                // Days; 0 is no limit, downloader.py L350.
                "retention" => number(value)
                    .and_then(|days| u32::try_from(days).ok())
                    .map(|days| server.retention_days = (days > 0).then_some(days)),
                "priority" => {
                    number(value).map(|value| server.priority = value.clamp(0, 99) as u32)
                }
                // Repeats the section's name.
                "name" => continue,
                "timeout"
                | "ssl_ciphers"
                | "required"
                | "pipelining_requests"
                | "expire_date"
                | "quota"
                | "usage_at_start"
                | "notes" => {
                    skipped.push((key, SkipReason::NoPlanField));
                    continue;
                }
                _ => {
                    skipped.push((key, SkipReason::UnknownKey));
                    continue;
                }
            };
            if read.is_none() {
                skipped.push((key, SkipReason::UnsupportedValue));
            }
        }
        // downloader.py L363: a server without a host is never used.
        if server.host.is_empty() {
            plan.skip(base, SkipReason::Incomplete);
            continue;
        }
        for (key, reason) in skipped {
            plan.skip(format!("{base}.{key}"), reason);
        }
        skip_sections(section, &base, SkipReason::UnknownKey, plan);
        if tls {
            server.tls = TlsMode::On(check);
        }
        // config.py L613: the name falls back to the section's.
        if server.display_name.is_empty() {
            server.display_name = section.name.clone();
        }
        places.insert(section.name.clone(), plan.servers.len());
        plan.servers.push(server);
    }
    Ok(places)
}

/// config.py L582. Before conversion 4 "2" was the strictest (cfg.py L936).
fn certificate_check(level: i64, conversion: i64) -> Option<CertificateCheck> {
    match level {
        0 => Some(CertificateCheck::Off),
        1 => Some(CertificateCheck::Minimal),
        2 if conversion < 4 => Some(CertificateCheck::Strict),
        2 => Some(CertificateCheck::Medium),
        3 => Some(CertificateCheck::Strict),
        _ => None,
    }
}

/// config.py L631-L648: ConfigCat.
fn read_categories(
    categories: &Section,
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<(), ImportError> {
    for (key, _) in &categories.keys {
        plan.skip(format!("categories.{key}"), SkipReason::UnknownKey);
    }
    if categories.sections.len() > MAX_CATEGORIES {
        return Err(ImportError::TooManyCategories);
    }
    for section in &categories.sections {
        let base = format!("categories.{}", section.name);
        let mut category = ImportedCategory::named(&section.name);
        for (key, value) in &section.keys {
            let read = match key.as_str() {
                "dir" => string(value).map(|dir| {
                    let dir = dir.trim();
                    let folder = dir.strip_suffix('*');
                    category.job_folders = folder.is_none();
                    category.folder = filled(folder.unwrap_or(dir));
                }),
                "script" => string(value).map(|name| category.scripts = category_script(name)),
                "priority" => number(value)
                    .and_then(category_priority)
                    .map(|priority| category.priority = Some(priority)),
                "pp" => string(value)
                    .and_then(post_processing)
                    .map(|choice| category.post_processing = choice),
                "name" => continue,
                "order" | "newzbin" => {
                    plan.skip(format!("{base}.{key}"), SkipReason::NoPlanField);
                    continue;
                }
                _ => {
                    plan.skip(format!("{base}.{key}"), SkipReason::UnknownKey);
                    continue;
                }
            };
            if read.is_none() {
                plan.skip(format!("{base}.{key}"), SkipReason::UnsupportedValue);
            }
        }
        skip_sections(section, &base, SkipReason::UnknownKey, plan);
        if let CategoryScripts::Named(names) = &category.scripts {
            for name in names {
                scripts.trigger(name, ScriptTrigger::PostProcessing)?;
                scripts.bind(name, &category.name)?;
                // The `*` category is what a category on "Default" uses.
                if category.name == "*" {
                    scripts.make_default(name)?;
                }
            }
        }
        plan.categories.push(category);
    }
    Ok(())
}

fn category_script(name: &str) -> CategoryScripts {
    if name.is_empty() || name.eq_ignore_ascii_case("default") {
        CategoryScripts::ClientDefault
    } else if names_script(name) {
        CategoryScripts::Named(vec![name.to_owned()])
    } else {
        CategoryScripts::NoScript
    }
}

fn names_script(name: &str) -> bool {
    !name.is_empty() && !name.eq_ignore_ascii_case("none")
}

/// constants.py L142-L149.
fn category_priority(value: i64) -> Option<CategoryPriority> {
    match value {
        2 => Some(CategoryPriority::Force),
        1 => Some(CategoryPriority::High),
        0 => Some(CategoryPriority::Normal),
        -1 => Some(CategoryPriority::Low),
        -2 => Some(CategoryPriority::Paused),
        -4 => Some(CategoryPriority::Stop),
        -100 => Some(CategoryPriority::ClientDefault),
        _ => None,
    }
}

/// misc.py L313: pp_to_opts. Empty is "Default", any other number is "3".
fn post_processing(value: &str) -> Option<Option<PostProcessing>> {
    match value.trim() {
        "" => Some(None),
        "0" => Some(Some(PostProcessing::DownloadOnly)),
        "1" => Some(Some(PostProcessing::Repair)),
        "2" => Some(Some(PostProcessing::RepairUnpack)),
        other => other
            .parse::<i64>()
            .is_ok()
            .then_some(Some(PostProcessing::RepairUnpackDelete)),
    }
}

/// The text of a single value. `None` for a list, and for a value the reader
/// would replace with another key's (`%(name)s`).
fn string(value: &IniValue) -> Option<&str> {
    match value {
        IniValue::Text(text) if !interpolates(text) => Some(text),
        IniValue::Text(_) | IniValue::List(_) => None,
    }
}

fn interpolates(text: &str) -> bool {
    text.split_once("%(")
        .is_some_and(|(_, rest)| rest.contains(")s"))
}

/// A whole number, as config.py L153 reads numbers and misc.py L1237 switches.
fn number(value: &IniValue) -> Option<i64> {
    string(value)?.trim().parse().ok()
}

/// misc.py L606: the first number in the text and its K, M, G, T or P.
fn from_units(text: &str) -> Option<f64> {
    if text.trim().is_empty() {
        return Some(0.0);
    }
    if text.trim_start().starts_with('-') {
        return None;
    }
    let start = text.find(|c: char| c.is_ascii_digit())?;
    let rest = &text[start..];
    let end = rest
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(rest.len());
    let value: f64 = rest[..end].parse().ok()?;
    let power = match rest[end..].trim_start().chars().next() {
        Some('k' | 'K') => 1,
        Some('m' | 'M') => 2,
        Some('g' | 'G') => 3,
        Some('t' | 'T') => 4,
        Some('p' | 'P') => 5,
        _ => 0,
    };
    Some(value * 1024f64.powi(power))
}

/// config.py L1368-L1401: a marker, then two hex digits per character.
fn decode_password(text: &str) -> Option<String> {
    let Some(encoded) = text.strip_prefix("!!!encoded!!!") else {
        return Some(text.to_owned());
    };
    let digits: Vec<char> = encoded.chars().collect();
    digits
        .chunks(2)
        .map(|pair| {
            match pair {
                // Below 0x10 the client pads with a blank.
                [' ', low] => low.to_digit(16),
                [high, low] => Some(high.to_digit(16)? * 16 + low.to_digit(16)?),
                _ => None,
            }
            .and_then(char::from_u32)
        })
        .collect()
}
