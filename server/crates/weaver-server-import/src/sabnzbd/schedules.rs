// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `schedlines`, one line each: `enabled minute hour days action [arguments]`.

use std::collections::{BTreeSet, HashMap};

use super::{
    from_units,
    ini::{IniValue, Section},
    interpolates, string,
};
use crate::{
    ImportError, ImportPlan, ImportedSchedule, ImportedScheduleAction, ImportedServer,
    ImportedServerRef, ImportedTime, ImportedWeekday, MAX_SCHEDULES, SkipReason,
};

pub(super) const KEY: &str = "schedlines";

pub(super) fn read(
    misc: &Section,
    places: &HashMap<String, usize>,
    plan: &mut ImportPlan,
) -> Result<(), ImportError> {
    let lines = match misc.get(KEY) {
        None => return Ok(()),
        Some(IniValue::List(lines)) => lines,
        Some(IniValue::Text(text)) => {
            // The client splits a text at its blanks, which leaves no line whole.
            if !text.trim().is_empty() {
                plan.skip(format!("misc.{KEY}"), SkipReason::UnsupportedValue);
            }
            return Ok(());
        }
    };
    if lines.len() > MAX_SCHEDULES {
        return Err(ImportError::TooManySchedules);
    }
    let context = Context {
        places,
        servers: &plan.servers,
        line_speed: misc
            .get("bandwidth_max")
            .and_then(string)
            .and_then(from_units)
            .unwrap_or(0.0),
    };
    let read: Vec<_> = lines.iter().map(|line| context.schedule(line)).collect();
    for (index, schedule) in read.into_iter().enumerate() {
        match schedule {
            Ok(schedule) => plan.schedule(schedule)?,
            Err(reason) => plan.skip(format!("misc.{KEY}[{}]", index + 1), reason),
        }
    }
    Ok(())
}

struct Context<'a> {
    /// The place in the plan of each `[servers]` section's server.
    places: &'a HashMap<String, usize>,
    servers: &'a [ImportedServer],
    /// Bytes per second; 0 when it is not set.
    line_speed: f64,
}

impl Context<'_> {
    /// One line, as the client's scheduler loads it.
    fn schedule(&self, line: &str) -> Result<ImportedSchedule, SkipReason> {
        if interpolates(line) {
            return Err(SkipReason::UnsupportedValue);
        }
        let mut words = line.split_whitespace();
        let [
            Some(enabled),
            Some(minute),
            Some(hour),
            Some(days),
            Some(action),
        ] = std::array::from_fn(|_| words.next())
        else {
            return Err(SkipReason::IgnoredByClient);
        };
        let arguments: Vec<&str> = words.collect();
        let action = self.action(&action.to_lowercase(), &arguments)?;
        let time = match (hour.parse(), minute.parse()) {
            (Ok(hour), Ok(minute)) => ImportedTime::at(hour, minute),
            _ => None,
        };
        Ok(ImportedSchedule {
            days: week_days(days).ok_or(SkipReason::UnsupportedValue)?,
            time: time.ok_or(SkipReason::UnsupportedValue)?,
            enabled: enabled == "1",
            action,
        })
    }

    fn action(
        &self,
        action: &str,
        arguments: &[&str],
    ) -> Result<ImportedScheduleAction, SkipReason> {
        Ok(match action {
            "pause" => ImportedScheduleAction::PauseDownload,
            // Both are for the same three things.
            "pause_all" => ImportedScheduleAction::PauseAll,
            "resume" => ImportedScheduleAction::ResumeAll,
            "pause_post" => ImportedScheduleAction::PausePostProcessing,
            "resume_post" => ImportedScheduleAction::ResumePostProcessing,
            "speedlimit" => ImportedScheduleAction::DownloadLimit(self.rate(only(arguments)?)?),
            "enable_server" => ImportedScheduleAction::ServerOn(self.server(only(arguments)?)),
            "disable_server" => ImportedScheduleAction::ServerOff(self.server(only(arguments)?)),
            "scan_folder" => ImportedScheduleAction::ScanWatchFolder,
            "rss_scan" => ImportedScheduleAction::FetchFeeds,
            "enable_quota" => ImportedScheduleAction::QuotaOn,
            "disable_quota" => ImportedScheduleAction::QuotaOff,
            // Failed jobs go with their files; finished ones leave theirs.
            "remove_failed" => ImportedScheduleAction::RemoveFailed,
            "remove_completed" => ImportedScheduleAction::RemoveCompleted,
            "shutdown" | "restart" | "create_backup" | "pause_all_low" | "pause_all_normal"
            | "pause_all_high" | "resume_all_low" | "resume_all_normal" | "resume_all_high"
            | "pause_cat" | "resume_cat" => return Err(SkipReason::Schedule),
            _ => return Err(SkipReason::IgnoredByClient),
        })
    }

    /// The rate a speed limit sets.
    fn rate(&self, text: &str) -> Result<Option<u64>, SkipReason> {
        let rate = from_units(text).ok_or(SkipReason::UnsupportedValue)?;
        let rate = if text.contains('%') || (rate > 0.0 && rate < 101.0) {
            let percent: u32 = text
                .trim_matches(['%', ' '])
                .parse()
                .map_err(|_| SkipReason::UnsupportedValue)?;
            if self.line_speed < 1.0 {
                return Err(SkipReason::UnsupportedValue);
            }
            self.line_speed.trunc() * f64::from(percent) / 100.0
        } else {
            rate
        };
        Ok(Some(rate as u64).filter(|rate| *rate > 0))
    }

    fn server(&self, name: &str) -> ImportedServerRef {
        ImportedServerRef::new(name, self.places.get(name).copied(), self.servers)
    }
}

/// The one argument the action takes. The client ignores a line without one.
fn only<'a>(arguments: &[&'a str]) -> Result<&'a str, SkipReason> {
    match arguments {
        [argument] => Ok(argument),
        [] => Err(SkipReason::IgnoredByClient),
        [..] => Err(SkipReason::UnsupportedValue),
    }
}

/// Anything but digits is every day. `None` when no day of the week is named.
fn week_days(text: &str) -> Option<BTreeSet<ImportedWeekday>> {
    if !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some(BTreeSet::new());
    }
    let days: BTreeSet<_> = text
        .chars()
        .filter_map(|day| day.to_digit(10))
        .filter_map(ImportedWeekday::numbered)
        .collect();
    match days.len() {
        0 => None,
        7 => Some(BTreeSet::new()),
        _ => Some(days),
    }
}
