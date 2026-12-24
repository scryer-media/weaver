// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Sizes and times as SABnzbd writes them.

use std::time::{SystemTime, UNIX_EPOCH};

const KIB: f64 = 1024.0;

pub(super) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

pub(super) fn kib(bytes: u64) -> String {
    format!("{:.2}", bytes as f64 / KIB)
}

pub(super) fn mib(bytes: u64) -> String {
    format!("{:.2}", bytes as f64 / (KIB * KIB))
}

pub(super) fn gib(bytes: u64) -> String {
    format!("{:.2}", bytes as f64 / (KIB * KIB * KIB))
}

// `1.5 GB` for a `postfix` of `B`; a plain number below 1 KiB with none.
pub(super) fn to_units(bytes: u64, postfix: &str) -> String {
    const UNITS: [&str; 6] = ["", "K", "M", "G", "T", "P"];
    let decimals = |unit: usize| usize::from(unit > 1);
    let rounded = |value: f64, unit: usize| {
        let scale = if decimals(unit) == 0 { 1.0 } else { 10.0 };
        (value * scale).round() / scale
    };
    let mut value = bytes as f64;
    let mut unit = 0;
    while unit + 1 < UNITS.len() && rounded(value, unit) >= KIB {
        value /= KIB;
        unit += 1;
    }
    let number = format!("{value:.*}", decimals(unit));
    if unit == 0 && postfix.is_empty() {
        number
    } else {
        format!("{number} {}{postfix}", UNITS[unit])
    }
}

// How long `bytes` take at `speed` bytes a second: `H:MM:SS`, with the days
// in front from one day on. Zero when nothing moves.
pub(super) fn time_left(bytes: u64, speed: u64) -> String {
    let secs = bytes.checked_div(speed).unwrap_or(0);
    let (minutes, seconds) = (secs / 60, secs % 60);
    let (hours, minutes) = (minutes / 60, minutes % 60);
    let (days, hours) = (hours / 24, hours % 24);
    if days > 0 {
        format!("{days}:{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{hours}:{minutes:02}:{seconds:02}")
    }
}

// The whole percent of `total` that is no longer `left`.
pub(super) fn percent_done(total: u64, left: u64) -> u64 {
    let done = u128::from(total.saturating_sub(left)) * 100;
    done.checked_div(u128::from(total)).unwrap_or(0) as u64
}
