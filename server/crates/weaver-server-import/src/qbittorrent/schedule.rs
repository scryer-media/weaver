// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The hours the alternative rates are in force.

use std::collections::BTreeSet;

use super::{Settings, rate, value::QtValue};
use crate::{
    ImportError, ImportPlan, ImportedSchedule, ImportedScheduleAction, ImportedTime,
    ImportedWeekday, SkipReason,
};

const ENABLED: &str = "BitTorrent/Session/BandwidthSchedulerEnabled";
const ALTERNATIVE_DOWNLOAD: &str = "BitTorrent/Session/AlternativeGlobalDLSpeedLimit";
const ALTERNATIVE_UPLOAD: &str = "BitTorrent/Session/AlternativeGlobalUPSpeedLimit";
const START: &str = "Preferences/Scheduler/start_time";
const END: &str = "Preferences/Scheduler/end_time";
const DAYS: &str = "Preferences/Scheduler/days";

/// What an alternative rate is until it is set.
const DEFAULT_RATE: Option<u64> = Some(10 * 1024);
/// The hours until they are set: 08:00 to 20:00.
const DEFAULT_START: u32 = 8 * 60;
const DEFAULT_END: u32 = 20 * 60;
const DAY: u32 = 24 * 60;

pub(super) fn read(settings: &mut Settings, plan: &mut ImportPlan) -> Result<(), ImportError> {
    let enabled = settings.take(ENABLED, plan, QtValue::bool).unwrap_or(false);
    let set_up = [START, END, DAYS]
        .iter()
        .any(|key| settings.find(key).is_some());
    if !enabled && !set_up {
        for key in [ALTERNATIVE_DOWNLOAD, ALTERNATIVE_UPLOAD] {
            settings.leave(key, SkipReason::NoPlanField, plan);
        }
        return Ok(());
    }
    let mut alternative = |key| settings.take(key, plan, rate).unwrap_or(DEFAULT_RATE);
    let download = alternative(ALTERNATIVE_DOWNLOAD);
    let upload = alternative(ALTERNATIVE_UPLOAD);
    let start = settings.take(START, plan, minutes).unwrap_or(DEFAULT_START);
    let end = settings.take(END, plan, minutes).unwrap_or(DEFAULT_END);
    // Before version 1 of the config the days were a number.
    let numbered = settings.version < 1;
    let days = settings
        .take(DAYS, plan, |value| week_days(value, numbered))
        .unwrap_or_default();
    if start == end {
        plan.skip(END, SkipReason::UnsupportedValue);
        return Ok(());
    }
    // Hours that go past midnight belong to the day they start on.
    let end_days = if start > end {
        days.iter().map(|day| day.next()).collect()
    } else {
        days.clone()
    };
    let limits = plan.limits;
    for (days, at, download, upload) in [
        (days, start, download, upload),
        (end_days, end, limits.download, limits.upload),
    ] {
        let Some(time) = ImportedTime::at(at / 60, at % 60) else {
            continue;
        };
        for action in [
            ImportedScheduleAction::DownloadLimit(download),
            ImportedScheduleAction::UploadLimit(upload),
        ] {
            plan.schedule(ImportedSchedule {
                days: days.clone(),
                time,
                enabled,
                action,
            })?;
        }
    }
    Ok(())
}

/// Whole minutes since midnight.
fn minutes(value: &QtValue) -> Option<u32> {
    value
        .time()
        .map(|time| time / 60_000)
        .filter(|minutes| *minutes < DAY)
}

/// Empty is every day.
fn week_days(value: &QtValue, numbered: bool) -> Option<BTreeSet<ImportedWeekday>> {
    use ImportedWeekday::{Friday, Monday, Saturday, Sunday, Thursday, Tuesday, Wednesday};
    const WEEKDAY: &[ImportedWeekday] = &[Monday, Tuesday, Wednesday, Thursday, Friday];
    const WEEKEND: &[ImportedWeekday] = &[Saturday, Sunday];
    let text = value.text()?;
    let days: &[ImportedWeekday] = match text.as_str() {
        "EveryDay" => &[],
        "Weekday" => WEEKDAY,
        "Weekend" => WEEKEND,
        "Monday" => &[Monday],
        "Tuesday" => &[Tuesday],
        "Wednesday" => &[Wednesday],
        "Thursday" => &[Thursday],
        "Friday" => &[Friday],
        "Saturday" => &[Saturday],
        "Sunday" => &[Sunday],
        number if numbered => match number.trim().parse::<u32>().ok()? {
            0 => &[],
            1 => WEEKDAY,
            2 => WEEKEND,
            day => return ImportedWeekday::numbered(day - 2).map(|day| BTreeSet::from([day])),
        },
        _ => return None,
    };
    Some(days.iter().copied().collect())
}
