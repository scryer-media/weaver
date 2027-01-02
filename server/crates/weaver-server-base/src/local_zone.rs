// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The zone the process keeps its local time in.
//!
//! It is the one `TZ` names, else the host's own, else UTC. A `TZ` that names
//! no zone counts as none: local time stays the host's. What was found is kept
//! for five minutes, since every log line asks.

use std::sync::{PoisonError, RwLock};
use std::time::{Duration, Instant};

use jiff::tz::{AmbiguousOffset, Offset, TimeZone};
use jiff::{Timestamp, ZonedDateTime, civil};

use crate::date_text::offset_text;

const KEPT_FOR: Duration = Duration::from_secs(5 * 60);

struct Found {
    zone: TimeZone,
    at: Instant,
}

static FOUND: RwLock<Option<Found>> = RwLock::new(None);

pub fn local_zone() -> TimeZone {
    if let Some(found) = FOUND
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        && found.at.elapsed() < KEPT_FOR
    {
        return found.zone.clone();
    }
    // Looked for outside the lock: two at once find the same.
    let named = std::env::var_os("TZ");
    let zone = zone_for(named.as_ref().map(|name| name.as_encoded_bytes()));
    *FOUND.write().unwrap_or_else(PoisonError::into_inner) = Some(Found {
        zone: zone.clone(),
        at: Instant::now(),
    });
    zone
}

fn zone_for(named: Option<&[u8]>) -> TimeZone {
    TimeZone::try_system_with_tz_env(named)
        .or_else(|_| TimeZone::try_system_with_tz_env(None))
        .unwrap_or(TimeZone::UTC)
}

/// An instant in the process's local time.
pub fn to_local(at: Timestamp) -> ZonedDateTime {
    at.to_zoned_datetime(local_zone())
}

/// The system clock's reading in the process's local time.
pub fn now() -> ZonedDateTime {
    to_local(Timestamp::now())
}

/// The instant a local time is, the first of two where a clock change
/// repeats it. None where one skips it, or for one out of range.
pub fn first_instant(zone: &TimeZone, at: civil::DateTime) -> Option<Timestamp> {
    let found = zone.to_ambiguous_timestamp(at);
    match found.offset() {
        AmbiguousOffset::Gap { .. } => None,
        AmbiguousOffset::Unambiguous { .. } | AmbiguousOffset::Fold { .. } => found.earlier().ok(),
    }
}

/// The zone a local window is reckoned in, as it stands at one instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowZone {
    // `TZ` as the operator wrote it, which need name no zone.
    written: Option<String>,
    zone: TimeZone,
    offset: Offset,
}

impl WindowZone {
    /// The zone of `now`, labelled with `written` where the operator wrote one.
    pub fn new(written: Option<String>, now: &ZonedDateTime) -> Self {
        Self {
            written,
            zone: now.time_zone().clone(),
            offset: now.offset(),
        }
    }

    /// The zone of `now`, labelled as `TZ` has it.
    pub fn from_env(now: &ZonedDateTime) -> Self {
        Self::new(std::env::var("TZ").ok(), now)
    }

    /// Its name in the zone database, when it has one.
    pub fn iana_name(&self) -> Option<&str> {
        if self.zone.is_unknown() {
            return None;
        }
        self.zone.iana_name()
    }

    /// How far it is ahead of UTC.
    pub fn offset_seconds(&self) -> i32 {
        self.offset.seconds()
    }

    /// The label the API has always given it: `TZ` as written, else the offset.
    pub fn label(&self) -> String {
        self.written
            .clone()
            .unwrap_or_else(|| offset_text(self.offset))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offset_at(zone: &TimeZone, seconds: i64) -> i32 {
        zone.to_offset(Timestamp::from_second(seconds).unwrap())
            .seconds()
    }

    #[test]
    fn a_named_zone_is_the_local_one() {
        // 2026-01-15 and 2026-07-15.
        let denver = zone_for(Some(b"America/Denver"));
        assert_eq!(offset_at(&denver, 1_768_435_200), -7 * 3600);
        assert_eq!(offset_at(&denver, 1_784_073_600), -6 * 3600);
        assert_eq!(
            zone_for(Some(b":America/Denver")).iana_name(),
            Some("America/Denver")
        );
        let rule = zone_for(Some(b"MST7MDT,M3.2.0,M11.1.0"));
        assert_eq!(offset_at(&rule, 1_784_073_600), -6 * 3600);
        assert_eq!(offset_at(&zone_for(Some(b"")), 0), 0);
        assert_eq!(offset_at(&zone_for(Some(b"UTC")), 0), 0);
    }

    // As with no `TZ` at all, not UTC.
    #[test]
    fn a_name_that_is_no_zone_gives_the_hosts() {
        let host = zone_for(None);
        for named in [&b"Mars/Olympus"[..], b"nonsense", b"\xff\xfe"] {
            assert_eq!(zone_for(Some(named)), host, "{named:?}");
        }
        assert!(!host.is_unknown());
    }

    #[test]
    fn a_windows_zone_is_its_name_and_offset_and_keeps_its_label() {
        // 2026-01-15.
        let at = Timestamp::from_second(1_768_435_200).unwrap();
        let denver = zone_for(Some(b"America/Denver"));
        let rule = zone_for(Some(b"MST7MDT,M3.2.0,M11.1.0"));
        for (written, zone, name, offset, label) in [
            (
                Some("America/Denver"),
                denver.clone(),
                Some("America/Denver"),
                -25_200,
                "America/Denver",
            ),
            (None, denver, Some("America/Denver"), -25_200, "-07:00"),
            (
                Some("MST7MDT,M3.2.0,M11.1.0"),
                rule,
                None,
                -25_200,
                "MST7MDT,M3.2.0,M11.1.0",
            ),
            (None, TimeZone::UTC, Some("UTC"), 0, "+00:00"),
            (None, TimeZone::unknown(), None, 0, "+00:00"),
        ] {
            let found = WindowZone::new(written.map(str::to_owned), &at.to_zoned_datetime(zone));
            assert_eq!(found.iana_name(), name, "{label}");
            assert_eq!(found.offset_seconds(), offset, "{label}");
            assert_eq!(found.label(), label);
        }
    }

    #[test]
    fn a_repeated_local_time_is_its_first_and_a_skipped_one_is_none() {
        let denver = zone_for(Some(b"America/Denver"));
        let seconds =
            |at: civil::DateTime| first_instant(&denver, at).map(|found| found.as_second());
        // 01:30 MDT, an hour before 01:30 MST.
        assert_eq!(
            seconds(civil::date(2026, 11, 1).at(1, 30, 0, 0)),
            Some(1_793_518_200)
        );
        assert_eq!(seconds(civil::date(2026, 3, 8).at(2, 30, 0, 0)), None);
        assert_eq!(
            seconds(civil::date(2026, 3, 8).at(3, 0, 0, 0)),
            Some(1_772_960_400)
        );
    }
}
