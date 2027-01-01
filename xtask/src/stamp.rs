// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The forms xtask writes a time in.

use jiff::{Timestamp, ZonedDateTime, tz::TimeZone};

const FILE: &str = "%Y%m%d-%H%M%S";
const RECORD: &str = "%Y-%m-%dT%H:%M:%S%.f%:z";

pub(crate) fn utc_now() -> ZonedDateTime {
    Timestamp::now().to_zoned_datetime(TimeZone::UTC)
}

// For a file or folder name: `20260102-030405`.
pub(crate) fn for_file(at: &ZonedDateTime) -> String {
    at.strftime(FILE).to_string()
}

// For a record: `2026-01-02T03:04:05.678+00:00`.
pub(crate) fn for_record(at: &ZonedDateTime) -> String {
    at.strftime(RECORD).to_string()
}
