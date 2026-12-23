// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `nzbget.conf` as NZBGet 26 reads it. `Options.cpp` below is that program's.

mod keys;
mod options;

use self::options::{Holds, Options};
use crate::{
    CategoryScripts, CertificateCheck, ImportError, ImportPlan, ImportedCategory, ImportedServer,
    ImportedValue, MAX_CATEGORIES, MAX_SERVERS, PostProcessing, ScriptTrigger, Secret, SkipReason,
    TlsMode, scripts::ScriptSet, text::filled,
};

/// How far each numbered list was read; the client stops at the first gap.
struct Counts {
    servers: usize,
    categories: usize,
    tasks: usize,
    feeds: usize,
}

pub(crate) fn parse(text: &str) -> Result<ImportPlan, ImportError> {
    let mut plan = ImportPlan::default();
    let mut options = Options::read(text, &mut plan)?;
    let mut scripts = ScriptSet::new(true);

    // Options.cpp L274 names the folders; NzbDir is the watched one.
    plan.folders.complete = folder(&mut options, "destdir", &mut plan);
    plan.folders.incomplete = folder(&mut options, "interdir", &mut plan);
    plan.folders.scripts = folder(&mut options, "scriptdir", &mut plan);
    plan.folders.watch = folder(&mut options, "nzbdir", &mut plan);
    // Its value is in every path that refers to it.
    options.mark("maindir");

    // Options.cpp L643: KiB per second, 0 for no cap. There is no upload cap.
    if let Some(rate) = options.take("downloadrate", &mut plan) {
        match rate.trim().parse::<u32>() {
            Ok(rate) => {
                plan.limits.download = (rate > 0).then_some(u64::from(rate) * 1024);
            }
            Err(_) => options.unsupported("downloadrate", &mut plan),
        }
    }

    // ExtensionManager.cpp Sort: this order first, then by name.
    let order = options
        .take("scriptorder", &mut plan)
        .map(|list| names(&list))
        .unwrap_or_default();

    // Options.cpp L1900: the three old lists are part of Extensions.
    if let Some(list) = options.take("extensions", &mut plan) {
        for name in names(&list) {
            scripts.make_default(&name)?;
        }
    }
    let mut in_categories = Vec::new();
    for (key, trigger, merge) in [
        ("scanscript", ScriptTrigger::Scan, true),
        ("queuescript", ScriptTrigger::Queue, true),
        ("feedscript", ScriptTrigger::Feed, false),
    ] {
        if let Some(list) = options.take(key, &mut plan) {
            for name in names(&list) {
                scripts.make_default(&name)?;
                scripts.trigger(&name, trigger)?;
                if merge {
                    in_categories.push(name);
                }
            }
        }
    }

    let counts = Counts {
        servers: read_servers(&mut options, &mut plan)?,
        categories: read_categories(&mut options, &in_categories, &mut plan, &mut scripts)?,
        tasks: read_tasks(&mut options, &mut plan, &mut scripts)?,
        feeds: read_feeds(&mut options, &mut plan, &mut scripts)?,
    };

    for name in options.left() {
        match name.split_once(':') {
            Some((script, option)) if !script.is_empty() && !option.is_empty() => {
                read_script_option(&mut options, &name, script, option, &mut plan, &mut scripts)?;
            }
            _ => {
                let reason = skip_reason(&keys::current_name(&name), &counts);
                plan.skip(name, reason);
            }
        }
    }

    plan.scripts = scripts.into_scripts();
    plan.scripts.sort_by_cached_key(|script| {
        let position = order
            .iter()
            .position(|name| name.eq_ignore_ascii_case(&script.file_name))
            .unwrap_or(usize::MAX);
        (position, script.file_name.clone())
    });
    Ok(plan)
}

fn folder(options: &mut Options, key: &str, plan: &mut ImportPlan) -> Option<String> {
    options.take(key, plan).and_then(|path| filled(&path))
}

/// Util.cpp L2337: names between `,` and `;`, trimmed, blanks dropped.
fn names(list: &str) -> Vec<String> {
    list.split([',', ';'])
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Options.cpp L35.
fn switch(text: &str) -> Option<bool> {
    match text.to_ascii_lowercase().as_str() {
        "yes" | "true" | "1" | "on" | "enable" | "enabled" => Some(true),
        "no" | "false" | "0" | "off" | "disable" | "disabled" => Some(false),
        _ => None,
    }
}

/// Reads one option through `convert`. A value it does not know is reported
/// and `default` stands.
fn read<T>(
    options: &mut Options,
    plan: &mut ImportPlan,
    key: &str,
    default: T,
    convert: impl Fn(&str) -> Option<T>,
) -> T {
    let Some(text) = options.take(key, plan) else {
        return default;
    };
    match convert(&text) {
        Some(value) => value,
        None => {
            options.unsupported(key, plan);
            default
        }
    }
}

/// Whole numbers; a blank one is the client's 0.
fn count(text: &str) -> Option<u32> {
    let text = text.trim();
    if text.is_empty() {
        Some(0)
    } else {
        text.parse().ok()
    }
}

/// Options.cpp L987: InitServers.
fn read_servers(options: &mut Options, plan: &mut ImportPlan) -> Result<usize, ImportError> {
    // Notes, IpVersion and CertVerification alone do not make a server.
    const DEFINES: [&str; 15] = [
        "active",
        "name",
        "level",
        "group",
        "host",
        "port",
        "optional",
        "username",
        "password",
        "connections",
        "joingroup",
        "encryption",
        "cipher",
        "retention",
        "quota",
    ];
    let mut number = 1;
    loop {
        let key = |field: &str| format!("server{number}.{field}");
        if !DEFINES.iter().any(|field| options.is_set(&key(field))) {
            return Ok(number - 1);
        }
        if number > MAX_SERVERS {
            return Err(ImportError::TooManyServers);
        }
        let complete = ["host", "port", "connections"]
            .iter()
            .all(|field| options.is_set(&key(field)));
        let host = options
            .take(&key("host"), plan)
            .and_then(|host| filled(host.trim()));
        let Some(host) = host.filter(|_| complete) else {
            for field in keys::SERVER {
                options.mark(&key(field));
            }
            plan.skip(format!("Server{number}"), SkipReason::Incomplete);
            number += 1;
            continue;
        };
        let password = match options.take_any(&key("password")) {
            Some((value, Holds::PlainText | Holds::Password)) => filled(&value).map(Secret::new),
            Some((_, Holds::OwnCredential)) => {
                options.unsupported(&key("password"), plan);
                None
            }
            None => None,
        };
        let tls = read(options, plan, &key("encryption"), false, switch);
        let check = read(
            options,
            plan,
            &key("certverification"),
            CertificateCheck::Strict,
            certificate_check,
        );
        let retention = read(options, plan, &key("retention"), 0, count);
        let server = ImportedServer {
            display_name: options
                .take(&key("name"), plan)
                .and_then(|name| filled(name.trim()))
                .unwrap_or_else(|| host.clone()),
            host,
            port: read(options, plan, &key("port"), 119, |text| {
                text.trim().parse::<u16>().ok().filter(|port| *port > 0)
            }),
            tls: if tls {
                TlsMode::On(check)
            } else {
                TlsMode::Off
            },
            user_name: options
                .take(&key("username"), plan)
                .and_then(|name| filled(&name)),
            password,
            connections: read(options, plan, &key("connections"), 1, count),
            priority: read(options, plan, &key("level"), 0, count),
            enabled: read(options, plan, &key("active"), true, switch),
            retention_days: (retention > 0).then_some(retention),
            optional: read(options, plan, &key("optional"), false, switch),
        };
        plan.servers.push(server);
        number += 1;
    }
}

/// Options.cpp L1041.
fn certificate_check(text: &str) -> Option<CertificateCheck> {
    match text.to_ascii_lowercase().as_str() {
        "none" => Some(CertificateCheck::Off),
        "minimal" => Some(CertificateCheck::Minimal),
        "strict" => Some(CertificateCheck::Strict),
        _ => None,
    }
}

/// Options.cpp L1095: InitCategories.
fn read_categories(
    options: &mut Options,
    in_categories: &[String],
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<usize, ImportError> {
    let mut number = 1;
    loop {
        let key = |field: &str| format!("category{number}.{field}");
        if !keys::CATEGORY
            .iter()
            .any(|field| options.is_set(&key(field)))
        {
            return Ok(number - 1);
        }
        if number > MAX_CATEGORIES {
            return Err(ImportError::TooManyCategories);
        }
        let Some(name) = options
            .take(&key("name"), plan)
            .and_then(|name| filled(&name))
        else {
            for field in keys::CATEGORY {
                options.mark(&key(field));
            }
            plan.skip(format!("Category{number}"), SkipReason::Incomplete);
            number += 1;
            continue;
        };
        let mut category = ImportedCategory::named(&name);
        category.folder = folder(options, &key("destdir"), plan);
        category.post_processing = read(options, plan, &key("unpack"), None, |text| {
            switch(text).map(|unpack| {
                Some(if unpack {
                    PostProcessing::UnpackOn
                } else {
                    PostProcessing::UnpackOff
                })
            })
        });
        // An empty list falls back to the global one, QueueScript.cpp L371.
        let mut list = options
            .take(&key("extensions"), plan)
            .map(|list| names(&list))
            .unwrap_or_default();
        if !list.is_empty() {
            for script in in_categories {
                if !list.iter().any(|name| name.eq_ignore_ascii_case(script)) {
                    list.push(script.clone());
                }
            }
            for script in &list {
                scripts.bind(script, &name)?;
            }
            category.scripts = CategoryScripts::Named(list);
        }
        plan.categories.push(category);
        number += 1;
    }
}

/// Options.cpp L1230: InitScheduler. Only a task that runs scripts is of use.
fn read_tasks(
    options: &mut Options,
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<usize, ImportError> {
    let mut number = 1;
    loop {
        let key = |field: &str| format!("task{number}.{field}");
        if !keys::TASK.iter().any(|field| options.is_set(&key(field))) {
            return Ok(number - 1);
        }
        let runs_script = options.is_set(&key("time"))
            && options
                .take(&key("command"), plan)
                .is_some_and(|command| command.eq_ignore_ascii_case("script"));
        if runs_script {
            // The names moved from Process to Param.
            for field in ["param", "process"] {
                let list = options
                    .take(&key(field), plan)
                    .map(|list| names(&list))
                    .unwrap_or_default();
                for name in &list {
                    scripts.trigger(name, ScriptTrigger::Scheduler)?;
                }
                if !list.is_empty() {
                    break;
                }
            }
        } else if options.is_set(&key("command")) {
            plan.skip(format!("Task{number}.Command"), SkipReason::Schedule);
            options.mark(&key("command"));
        }
        number += 1;
    }
}

/// Options.cpp L1151: InitFeeds. Only the scripts a feed names are of use.
fn read_feeds(
    options: &mut Options,
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<usize, ImportError> {
    let mut number = 1;
    loop {
        let key = |field: &str| format!("feed{number}.{field}");
        if !keys::FEED.iter().any(|field| options.is_set(&key(field))) {
            return Ok(number - 1);
        }
        if let Some(list) = options.take(&key("extensions"), plan) {
            for name in names(&list) {
                scripts.trigger(&name, ScriptTrigger::Feed)?;
            }
        }
        number += 1;
    }
}

/// `<Script>:<Option>=value`, Options.cpp L1645.
fn read_script_option(
    options: &mut Options,
    written: &str,
    script: &str,
    option: &str,
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<(), ImportError> {
    let key = keys::current_name(written);
    let value = match options.take_any(&key) {
        Some((_, Holds::OwnCredential)) => {
            options.unsupported(&key, plan);
            return Ok(());
        }
        Some((value, Holds::Password)) => ImportedValue::Secret(Secret::new(value)),
        Some((value, Holds::PlainText)) => ImportedValue::Plain(value),
        None => return Ok(()),
    };
    scripts.option(script, option, value)
}

/// Why an option no plan field takes is left out.
fn skip_reason(key: &str, counts: &Counts) -> SkipReason {
    if let Some((_, _, reason)) = keys::OPTIONS
        .iter()
        .find(|(name, _, _)| name.eq_ignore_ascii_case(key))
    {
        return *reason;
    }
    for (prefix, fields, read, reason) in [
        (
            "server",
            keys::SERVER,
            counts.servers,
            SkipReason::NoPlanField,
        ),
        (
            "category",
            keys::CATEGORY,
            counts.categories,
            SkipReason::NoPlanField,
        ),
        ("task", keys::TASK, counts.tasks, SkipReason::Schedule),
        ("feed", keys::FEED, counts.feeds, SkipReason::Rss),
    ] {
        if let Some((number, field)) = keys::numbered(key, prefix)
            && fields.contains(&field)
        {
            return match number {
                Some(number) if (1..=read).contains(&number) => reason,
                Some(_) | None => SkipReason::IgnoredByClient,
            };
        }
    }
    if keys::IGNORED
        .iter()
        .any(|name| name.eq_ignore_ascii_case(key))
    {
        SkipReason::IgnoredByClient
    } else {
        SkipReason::UnknownKey
    }
}
