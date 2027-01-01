// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use jiff::civil::{self, Date, DateTime, Time};
use jiff::tz::{Offset, TimeZone};
use jiff::{SignedDuration, ToSpan, ZonedDateTime};

use crate::bandwidth::Weekday;
use crate::servers::{ServerDownloadQuotaConfig, ServerDownloadQuotaPeriod};
use std::range::Range;
use weaver_server_base::local_zone::first_instant;

// One quota period, in local time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaWindow {
    period: Range<ZonedDateTime>,
}

impl QuotaWindow {
    fn new(start: ZonedDateTime, end: ZonedDateTime) -> Self {
        Self {
            period: Range { start, end },
        }
    }

    pub fn starts_at(&self) -> &ZonedDateTime {
        &self.period.start
    }

    pub fn ends_at(&self) -> &ZonedDateTime {
        &self.period.end
    }
}

// A month's day, or its last where it is shorter.
fn day_in_month(month: Date, day: u8) -> Date {
    let day = i8::try_from(day)
        .unwrap_or(i8::MAX)
        .clamp(1, month.days_in_month());
    Date::new(month.year(), month.month(), day).expect("a day within its month")
}

// The local time `minutes_local` past a day's midnight.
fn reset_on(zone: &TimeZone, day: Date, minutes_local: u16) -> ZonedDateTime {
    let time = i8::try_from(minutes_local / 60)
        .ok()
        .zip(i8::try_from(minutes_local % 60).ok())
        .and_then(|(hour, minute)| Time::new(hour, minute, 0, 0).ok())
        .expect("valid local time");
    resolve_local_datetime(zone, day.to_datetime(time))
}

// A time the clocks go back over is the first of its two. One they skip is
// the first whole minute after it that there is.
fn resolve_local_datetime(zone: &TimeZone, at: DateTime) -> ZonedDateTime {
    const LONGEST_GAP_MINUTES: i64 = 180;
    let later = |minutes| at.saturating_add(SignedDuration::from_mins(minutes));
    for minutes in 0..=LONGEST_GAP_MINUTES {
        if let Some(instant) = first_instant(zone, later(minutes)) {
            return instant.to_zoned_datetime(zone.clone());
        }
    }
    Offset::UTC
        .to_timestamp(later(LONGEST_GAP_MINUTES))
        .expect("fallback local timestamp")
        .to_zoned_datetime(zone.clone())
}

fn compute_daily_window(now: &ZonedDateTime, reset_minutes: u16) -> QuotaWindow {
    let zone = now.time_zone();
    let today = now.date();
    let today_anchor = reset_on(zone, today, reset_minutes);
    let start = if *now >= today_anchor {
        today_anchor
    } else {
        let previous = today
            .yesterday()
            .expect("previous day exists for a daily quota window");
        reset_on(zone, previous, reset_minutes)
    };
    let next_day = start
        .date()
        .tomorrow()
        .expect("next day exists for a daily quota window");
    let end = reset_on(zone, next_day, reset_minutes);
    QuotaWindow::new(start, end)
}

fn compute_weekly_window(
    now: &ZonedDateTime,
    reset_weekday: Weekday,
    reset_minutes: u16,
) -> QuotaWindow {
    let zone = now.time_zone();
    let today = now.date();
    let since_reset = today.weekday().since(civil::Weekday::from(reset_weekday));
    let mut start_date = today.saturating_sub(since_reset.days());
    let mut start = reset_on(zone, start_date, reset_minutes);
    if *now < start {
        start_date = start_date.saturating_sub(1.week());
        start = reset_on(zone, start_date, reset_minutes);
    }
    let end = reset_on(zone, start_date.saturating_add(1.week()), reset_minutes);
    QuotaWindow::new(start, end)
}

fn compute_monthly_window(now: &ZonedDateTime, reset_day: u8, reset_minutes: u16) -> QuotaWindow {
    let zone = now.time_zone();
    let this_month = now.date().first_of_month();
    let current_anchor = reset_on(zone, day_in_month(this_month, reset_day), reset_minutes);
    let start_month = if *now >= current_anchor {
        this_month
    } else {
        this_month.saturating_sub(1.month())
    };
    let start = reset_on(zone, day_in_month(start_month, reset_day), reset_minutes);
    let end_month = start_month.saturating_add(1.month());
    let end = reset_on(zone, day_in_month(end_month, reset_day), reset_minutes);
    QuotaWindow::new(start, end)
}

// When a quota's periods begin and end, whatever holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaCalendar {
    pub period: ServerDownloadQuotaPeriod,
    pub reset_time_minutes_local: u16,
    pub weekly_reset_weekday: Weekday,
    pub monthly_reset_day: u8,
}

impl From<&ServerDownloadQuotaConfig> for QuotaCalendar {
    fn from(quota: &ServerDownloadQuotaConfig) -> Self {
        Self {
            period: quota.period,
            reset_time_minutes_local: quota.reset_time_minutes_local,
            weekly_reset_weekday: quota.weekly_reset_weekday,
            monthly_reset_day: quota.monthly_reset_day,
        }
    }
}

// The quota period containing `now`, or `None` for a one-time quota.
pub fn compute_window(now: &ZonedDateTime, quota: QuotaCalendar) -> Option<QuotaWindow> {
    Some(match quota.period {
        ServerDownloadQuotaPeriod::OneTime => return None,
        ServerDownloadQuotaPeriod::Daily => {
            compute_daily_window(now, quota.reset_time_minutes_local)
        }
        ServerDownloadQuotaPeriod::Weekly => compute_weekly_window(
            now,
            quota.weekly_reset_weekday,
            quota.reset_time_minutes_local,
        ),
        ServerDownloadQuotaPeriod::Monthly => {
            compute_monthly_window(now, quota.monthly_reset_day, quota.reset_time_minutes_local)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_datetime(year: i16, month: i8, day: i8, minutes_local: u16) -> ZonedDateTime {
        reset_on(
            &weaver_server_base::local_zone::local_zone(),
            civil::date(year, month, day),
            minutes_local,
        )
    }

    fn quota(period: ServerDownloadQuotaPeriod) -> ServerDownloadQuotaConfig {
        ServerDownloadQuotaConfig {
            enabled: true,
            period,
            limit_bytes: 1_000,
            reset_time_minutes_local: 8 * 60,
            weekly_reset_weekday: Weekday::Mon,
            monthly_reset_day: 31,
        }
    }

    #[test]
    fn one_time_quota_has_no_window() {
        let now = local_datetime(2026, 3, 12, 7 * 60 + 30);
        assert!(
            compute_window(&now, (&quota(ServerDownloadQuotaPeriod::OneTime)).into()).is_none()
        );
    }

    #[test]
    fn daily_window_rolls_back_before_anchor() {
        let now = local_datetime(2026, 3, 12, 7 * 60 + 30);
        let window =
            compute_window(&now, (&quota(ServerDownloadQuotaPeriod::Daily)).into()).unwrap();
        assert_eq!(window.starts_at().date(), civil::date(2026, 3, 11));
        assert_eq!(window.ends_at().date(), civil::date(2026, 3, 12));
    }

    #[test]
    fn weekly_window_uses_anchor_weekday() {
        let now = local_datetime(2026, 3, 12, 10 * 60);
        let window =
            compute_window(&now, (&quota(ServerDownloadQuotaPeriod::Weekly)).into()).unwrap();
        assert_eq!(window.starts_at().weekday(), civil::Weekday::Monday);
        assert_eq!(window.ends_at().weekday(), civil::Weekday::Monday);
        assert_eq!(
            (window.ends_at().date() - window.starts_at().date()).get_days(),
            7
        );
    }

    #[test]
    fn monthly_window_clamps_short_months_before_anchor() {
        let now = local_datetime(2026, 2, 28, 7 * 60 + 30);
        let window =
            compute_window(&now, (&quota(ServerDownloadQuotaPeriod::Monthly)).into()).unwrap();
        assert_eq!(window.starts_at().date(), civil::date(2026, 1, 31));
        assert_eq!(window.ends_at().date(), civil::date(2026, 2, 28));
    }

    #[test]
    fn monthly_window_rolls_forward_after_clamped_anchor() {
        let now = local_datetime(2026, 2, 28, 12 * 60);
        let window =
            compute_window(&now, (&quota(ServerDownloadQuotaPeriod::Monthly)).into()).unwrap();
        assert_eq!(window.starts_at().date(), civil::date(2026, 2, 28));
        assert_eq!(window.ends_at().date(), civil::date(2026, 3, 31));
    }

    // A reset the clocks skip falls on the first minute after the gap, and one
    // they repeat on its first time round.
    #[test]
    fn a_reset_at_a_clock_change_is_a_real_time() {
        let denver = TimeZone::get("America/Denver").unwrap();
        let reset = |day, minutes| reset_on(&denver, day, minutes).to_string();
        assert_eq!(
            reset(civil::date(2026, 3, 8), 2 * 60 + 30),
            "2026-03-08T03:00:00-06:00[America/Denver]"
        );
        assert_eq!(
            reset(civil::date(2026, 11, 1), 60 + 30),
            "2026-11-01T01:30:00-06:00[America/Denver]"
        );
    }
}
