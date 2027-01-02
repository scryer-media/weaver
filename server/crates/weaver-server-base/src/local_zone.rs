// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The zone the process keeps its local time in.
//!
//! It is the one `TZ` names, else the host's own, else UTC. A `TZ` that names
//! no zone counts as none: local time stays the host's. What was found is kept
//! for five minutes, since every log line asks.

use std::sync::{PoisonError, RwLock};
use std::time::{Duration, Instant};

use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::{Timestamp, ZonedDateTime, civil};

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
