// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `Task<number>.*`: what the client's scheduler does, and when.

use std::collections::BTreeSet;

use super::{
    NumberedServer, keys, names,
    options::{Holds, Options},
};
use crate::{
    ImportError, ImportPlan, ImportedSchedule, ImportedScheduleAction, ImportedServer,
    ImportedServerRef, ImportedTime, ImportedWeekday, ScriptTrigger, SkipReason,
    scripts::ScriptSet,
};

#[derive(Clone, Copy)]
enum Command {
    PauseDownload,
    ResumeDownload,
    PausePostProcess,
    ResumePostProcess,
    DownloadRate,
    Script,
    Process,
    PauseScan,
    ResumeScan,
    ServerOn,
    ServerOff,
    FetchFeed,
}

impl Command {
    fn named(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "pausedownload" | "pause" => Self::PauseDownload,
            "unpausedownload" | "resumedownload" | "unpause" | "resume" => Self::ResumeDownload,
            "pausepostprocess" | "pausepost" => Self::PausePostProcess,
            "unpausepostprocess" | "resumepostprocess" | "unpausepost" | "resumepost" => {
                Self::ResumePostProcess
            }
            "downloadrate" | "setdownloadrate" | "rate" | "speed" => Self::DownloadRate,
            "script" => Self::Script,
            "process" => Self::Process,
            "pausescan" => Self::PauseScan,
            "unpausescan" | "resumescan" => Self::ResumeScan,
            "activateserver" | "activateservers" => Self::ServerOn,
            "deactivateserver" | "deactivateservers" => Self::ServerOff,
            "fetchfeed" | "fetchfeeds" => Self::FetchFeed,
            _ => return None,
        })
    }
}

/// Gives how many tasks there are; the client stops at the first gap.
pub(super) fn read(
    options: &mut Options,
    servers: &[NumberedServer],
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<usize, ImportError> {
    let mut number = 1;
    loop {
        let key = |field: &str| format!("task{number}.{field}");
        if !keys::TASK.iter().any(|field| options.is_set(&key(field))) {
            return Ok(number - 1);
        }
        for field in keys::TASK {
            options.mark(&key(field));
        }
        if options.is_set(&key("time")) && options.is_set(&key("command")) {
            read_task(options, key, servers, plan, scripts)?;
        } else {
            plan.skip(format!("Task{number}"), SkipReason::Incomplete);
        }
        number += 1;
    }
}

fn read_task(
    options: &mut Options,
    key: impl Fn(&str) -> String,
    servers: &[NumberedServer],
    plan: &mut ImportPlan,
    scripts: &mut ScriptSet,
) -> Result<(), ImportError> {
    let Some(command) = options.take(&key("command"), plan) else {
        return Ok(());
    };
    let Some(command) = Command::named(command.trim()) else {
        options.unsupported(&key("command"), plan);
        return Ok(());
    };
    let (param_key, param) = param(options, &key);
    let actions = match actions(command, param, servers, &plan.servers, scripts)? {
        Ok(actions) => actions,
        Err(Fault::Command) => {
            options.skip(&key("command"), SkipReason::Schedule, plan);
            return Ok(());
        }
        Err(Fault::NoParam) => {
            options.skip(&key("command"), SkipReason::IgnoredByClient, plan);
            return Ok(());
        }
        Err(Fault::Param) => {
            options.unsupported(&key(param_key), plan);
            return Ok(());
        }
    };
    let days = if options.is_set(&key("weekdays")) {
        let Some(text) = options.take(&key("weekdays"), plan) else {
            return Ok(());
        };
        let Some(days) = week_days(&text) else {
            options.unsupported(&key("weekdays"), plan);
            return Ok(());
        };
        days
    } else {
        BTreeSet::new()
    };
    let Some(times) = options.take(&key("time"), plan) else {
        return Ok(());
    };
    let mut at_start = false;
    for time in names(&times) {
        let time = match moment(&time) {
            Some(Moment::Time(time)) => time,
            Some(Moment::Start) => {
                at_start = true;
                continue;
            }
            // The client keeps the times before a wrong one.
            None => {
                options.unsupported(&key("time"), plan);
                break;
            }
        };
        for action in &actions {
            plan.schedule(ImportedSchedule {
                days: days.clone(),
                time,
                enabled: true,
                action: action.clone(),
            })?;
        }
    }
    if at_start {
        options.skip(&key("time"), SkipReason::Schedule, plan);
    }
    Ok(())
}

/// The value the command works with: under its older names when `Param` is
/// empty.
fn param(
    options: &mut Options,
    key: impl Fn(&str) -> String,
) -> (&'static str, Option<(String, Holds)>) {
    let mut empty = None;
    for field in ["param", "process", "downloadrate"] {
        match options.take_any(&key(field)) {
            Some((value, holds)) if !value.is_empty() => return (field, Some((value, holds))),
            Some(found) if field == "param" => empty = Some(found),
            Some(_) | None => {}
        }
    }
    ("param", empty)
}

enum Fault {
    /// Nothing the plan can state.
    Command,
    /// The client leaves the task out.
    NoParam,
    Param,
}

fn actions(
    command: Command,
    param: Option<(String, Holds)>,
    numbered: &[NumberedServer],
    servers: &[ImportedServer],
    scripts: &mut ScriptSet,
) -> Result<Result<Vec<ImportedScheduleAction>, Fault>, ImportError> {
    // The parameter of a command that needs one.
    let named = |param: Option<(String, Holds)>| match param {
        Some((value, Holds::PlainText)) if !value.is_empty() => Ok(value),
        Some((_, Holds::Password | Holds::OwnCredential)) => Err(Fault::Param),
        Some((_, Holds::PlainText)) | None => Err(Fault::NoParam),
    };
    let one = |action| Ok(Ok(vec![action]));
    match command {
        Command::PauseDownload => one(ImportedScheduleAction::PauseDownload),
        Command::ResumeDownload => one(ImportedScheduleAction::ResumeDownload),
        Command::PausePostProcess => one(ImportedScheduleAction::PausePostProcessing),
        Command::ResumePostProcess => one(ImportedScheduleAction::ResumePostProcessing),
        Command::PauseScan => one(ImportedScheduleAction::PauseWatchFolder),
        Command::ResumeScan => one(ImportedScheduleAction::ResumeWatchFolder),
        // A command line of the client's own.
        Command::Process => Ok(Err(Fault::Command)),
        // KiB per second; none at all is 0, which is no limit.
        Command::DownloadRate => {
            let rate = match param {
                None => return Ok(Err(Fault::NoParam)),
                Some((_, Holds::Password | Holds::OwnCredential)) => {
                    return Ok(Err(Fault::Param));
                }
                Some((text, Holds::PlainText)) if text.is_empty() => 0,
                Some((text, Holds::PlainText)) => match text.trim_start().parse::<u32>() {
                    Ok(rate) => rate,
                    Err(_) => return Ok(Err(Fault::Param)),
                },
            };
            one(ImportedScheduleAction::DownloadLimit(
                (rate > 0).then_some(u64::from(rate) * 1024),
            ))
        }
        Command::Script => {
            let list = match named(param) {
                Ok(list) => names(&list),
                Err(fault) => return Ok(Err(fault)),
            };
            let mut runs = Vec::with_capacity(list.len());
            for name in list {
                let name = scripts.trigger(&name, ScriptTrigger::Scheduler)?;
                runs.push(ImportedScheduleAction::RunScript(name.to_owned()));
            }
            Ok(Ok(runs))
        }
        Command::ServerOn => Ok(named(param).map(|list| {
            server_refs(&list, numbered, servers)
                .map(ImportedScheduleAction::ServerOn)
                .collect()
        })),
        Command::ServerOff => Ok(named(param).map(|list| {
            server_refs(&list, numbered, servers)
                .map(ImportedScheduleAction::ServerOff)
                .collect()
        })),
        // 0 is every feed. The feeds themselves are not in the plan.
        Command::FetchFeed => Ok(named(param).and_then(|list| {
            if names(&list).iter().any(|feed| feed == "0") {
                Ok(vec![ImportedScheduleAction::FetchFeeds])
            } else {
                Err(Fault::Command)
            }
        })),
    }
}

/// A server is meant by its number or by its
/// name, and the first that fits is the one.
fn server_refs(
    list: &str,
    numbered: &[NumberedServer],
    servers: &[ImportedServer],
) -> impl Iterator<Item = ImportedServerRef> {
    names(list).into_iter().map(|name| {
        let number = leading_number(&name);
        let found = numbered
            .iter()
            .zip(1..)
            .find(|(server, at)| *at == number || server.name.eq_ignore_ascii_case(&name))
            .map(|(server, _)| server);
        let place = found.and_then(|server| server.place);
        ImportedServerRef::new(&name, place, servers)
    })
}

/// The digits a text starts with; 0 when there are none.
fn leading_number(text: &str) -> u32 {
    let text = text.trim_start();
    let end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    match text[..end].parse() {
        Ok(number) => number,
        Err(_) if end == 0 => 0,
        Err(_) => u32::MAX,
    }
}

enum Moment {
    Time(ImportedTime),
    /// When the client starts.
    Start,
}

/// `HH:MM`, or `*:MM` for that minute of every hour.
fn moment(text: &str) -> Option<Moment> {
    if text == "*" {
        return Some(Moment::Start);
    }
    if !text
        .bytes()
        .all(|byte| matches!(byte, b'0'..=b'9' | b':' | b' ' | b'*'))
    {
        return None;
    }
    let (hour, minute) = text.split_once(':')?;
    if minute.contains(':') || minute.starts_with('*') {
        return None;
    }
    let minute = leading_number(minute);
    let time = if hour.starts_with('*') {
        ImportedTime::every_hour(minute)
    } else {
        ImportedTime::at(leading_number(hour), minute)
    };
    time.map(Moment::Time)
}

/// Days are numbers from 1 for Monday, with ranges. `None` is a list the client refuses.
fn week_days(text: &str) -> Option<BTreeSet<ImportedWeekday>> {
    let mut days = BTreeSet::new();
    let mut first = None;
    let mut range = false;
    for c in text.chars() {
        match c {
            ' ' => {}
            ',' => range = false,
            '-' => range = true,
            c => {
                let day = c.to_digit(10)?;
                let named = ImportedWeekday::numbered(day)?;
                if range {
                    let first = first.take().filter(|first| *first < day)?;
                    days.extend((first..=day).filter_map(ImportedWeekday::numbered));
                } else {
                    days.insert(named);
                    first = Some(day);
                }
                range = false;
            }
        }
    }
    if days.len() == 7 {
        days.clear();
    }
    Some(days)
}
