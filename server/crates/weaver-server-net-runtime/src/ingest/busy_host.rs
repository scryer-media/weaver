// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a host says that was asked too much: not to be asked again for a
//! while.

use reqwest::header::RETRY_AFTER;
use reqwest::{StatusCode, Url};

const DAY_SECS: i64 = 24 * 60 * 60;
/// How long one that says it was asked too much, and not for how long, is
/// not asked anything.
pub const SNOOZE_SECS: i64 = 60 * 60;
/// The longest it is not, whatever it says.
pub const MAX_SNOOZE_SECS: i64 = 30 * DAY_SECS;
/// The longest a host that says so is asked for no .torrent.
pub const MAX_BUSY_SECS: i64 = DAY_SECS;

/// Who a URL is asked of: its host, at its port or its scheme's own. Two at
/// one name are two.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Host {
    name: String,
    port: u16,
}

impl Host {
    pub fn of(url: &Url) -> Option<Self> {
        Some(Self {
            name: url.host_str()?.to_owned(),
            port: url.port_or_known_default()?,
        })
    }
}

/// A host that asked to be left alone, and for how many seconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusyHost {
    pub host: Host,
    pub secs: i64,
}

impl BusyHost {
    /// The host that gave `response`, when it asks to be left alone.
    pub fn of(response: &reqwest::Response, now: i64) -> Option<Self> {
        let secs = asked_to_wait(response, now)?.min(MAX_BUSY_SECS);
        let host = Host::of(response.url())?;
        Some(Self { host, secs })
    }
}

/// For how many seconds a refusal asks not to be asked again: what its
/// `Retry-After` says, in seconds or as a date, or an hour when it says only
/// that too much was asked. None for one that says neither.
pub fn asked_to_wait(response: &reqwest::Response, now: i64) -> Option<i64> {
    let status = response.status();
    if status.is_success() {
        return None;
    }
    retry_after(response, now)
        .or_else(|| (status == StatusCode::TOO_MANY_REQUESTS).then_some(SNOOZE_SECS))
}

fn retry_after(response: &reqwest::Response, now: i64) -> Option<i64> {
    let value = response.headers().get(RETRY_AFTER)?.to_str().ok()?.trim();
    let secs = match value.parse::<u64>() {
        Ok(secs) => i64::try_from(secs).unwrap_or(i64::MAX),
        Err(_) => chrono::DateTime::parse_from_rfc2822(value)
            .ok()?
            .timestamp()
            .saturating_sub(now),
    };
    Some(secs.clamp(1, MAX_SNOOZE_SECS))
}
