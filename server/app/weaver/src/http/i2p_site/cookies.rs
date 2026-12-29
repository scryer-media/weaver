// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The cookies of the sites shown in Weaver's frame. Weaver keeps them and
// gives each back to its own site; the browser has none of them.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use axum::http::HeaderValue;
use chrono::{DateTime, TimeDelta, Utc};

pub(super) const MAX_SITES: usize = 64;
pub(super) const MAX_COOKIES: usize = 50;
pub(super) const MAX_COOKIE_BYTES: usize = 4096;

struct Cookie {
    name: String,
    value: String,
    path: String,
    expires: Option<DateTime<Utc>>,
}

#[derive(Default)]
struct Kept {
    // In the order they were first set.
    cookies: Vec<Cookie>,
    used: u64,
}

#[derive(Default)]
struct Sites {
    by_host: HashMap<String, Kept>,
    uses: u64,
}

impl Sites {
    fn next_use(&mut self) -> u64 {
        self.uses = self.uses.saturating_add(1);
        self.uses
    }
}

// In memory alone, so a restart signs the operator out of every site.
#[derive(Default)]
pub(super) struct Jar(Mutex<Sites>);

impl Jar {
    // What `host` is sent as `Cookie` for `path`, the longest path first.
    pub(super) fn of(&self, host: &str, path: &str, now: DateTime<Utc>) -> Option<HeaderValue> {
        let mut sites = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let used = sites.next_use();
        let kept = sites.by_host.get_mut(host)?;
        kept.used = used;
        kept.cookies.retain(|cookie| cookie.lasts(now));
        let mut sent: Vec<&Cookie> = kept
            .cookies
            .iter()
            .filter(|cookie| covers(&cookie.path, path))
            .collect();
        sent.sort_by_key(|cookie| std::cmp::Reverse(cookie.path.len()));
        let sent: Vec<String> = sent
            .into_iter()
            .map(|cookie| format!("{}={}", cookie.name, cookie.value))
            .collect();
        let mut value = HeaderValue::from_str(&sent.join("; ")).ok()?;
        value.set_sensitive(true);
        (!sent.is_empty()).then_some(value)
    }

    // Keep what `host` set in its answer for `path`.
    pub(super) fn keep<'a>(
        &self,
        host: &str,
        path: &str,
        set: impl Iterator<Item = &'a HeaderValue>,
        now: DateTime<Utc>,
    ) {
        for cookie in set.filter_map(|set| Cookie::read(set.to_str().ok()?, path, now)) {
            self.put(host, cookie, now);
        }
    }

    fn put(&self, host: &str, cookie: Cookie, now: DateTime<Utc>) {
        let mut sites = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !sites.by_host.contains_key(host) {
            if !cookie.lasts(now) {
                return;
            }
            if sites.by_host.len() >= MAX_SITES {
                let oldest = sites.by_host.iter().min_by_key(|(_, kept)| kept.used);
                if let Some(oldest) = oldest.map(|(host, _)| host.clone()) {
                    sites.by_host.remove(&oldest);
                }
            }
        }
        let used = sites.next_use();
        let kept = sites.by_host.entry(host.to_owned()).or_default();
        kept.used = used;
        kept.cookies.retain(|kept| kept.lasts(now));
        let same = |kept: &Cookie| kept.name == cookie.name && kept.path == cookie.path;
        let at = kept.cookies.iter().position(same);
        match (at, cookie.lasts(now)) {
            (Some(at), true) => {
                if let Some(kept) = kept.cookies.get_mut(at) {
                    *kept = cookie;
                }
            }
            (Some(at), false) => {
                kept.cookies.remove(at);
            }
            (None, true) => {
                if kept.cookies.len() >= MAX_COOKIES {
                    kept.cookies.remove(0);
                }
                kept.cookies.push(cookie);
            }
            (None, false) => {}
        }
    }
}

impl Cookie {
    // `Secure` is not asked for, as the way to a site is I2P's own, and a
    // `Domain` widens nothing: a cookie is its one host's.
    fn read(set: &str, page: &str, now: DateTime<Utc>) -> Option<Self> {
        if set.len() > MAX_COOKIE_BYTES {
            return None;
        }
        let mut parts = set.split(';');
        let (name, value) = parts.next()?.split_once('=')?;
        let name = name.trim();
        if name.is_empty() {
            return None;
        }
        let mut path = None;
        let mut max_age = None;
        let mut date = None;
        for part in parts {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            let (key, value) = (key.trim(), value.trim());
            if key.eq_ignore_ascii_case("path") {
                path = Some(value).filter(|path| path.starts_with('/'));
            } else if key.eq_ignore_ascii_case("max-age") {
                max_age = value.parse::<i64>().ok();
            } else if key.eq_ignore_ascii_case("expires") {
                // Some write the date with dashes.
                date = DateTime::parse_from_rfc2822(&value.replace('-', " ")).ok();
            }
        }
        let expires = match max_age {
            Some(seconds) if seconds <= 0 => Some(DateTime::UNIX_EPOCH),
            // One too far off to be told is one that does not end.
            Some(seconds) => {
                TimeDelta::try_seconds(seconds).and_then(|age| now.checked_add_signed(age))
            }
            None => date.map(|date| date.to_utc()),
        };
        Some(Self {
            name: name.to_owned(),
            value: value.trim().to_owned(),
            path: path.unwrap_or_else(|| folder(page)).to_owned(),
            expires,
        })
    }

    fn lasts(&self, now: DateTime<Utc>) -> bool {
        self.expires.is_none_or(|expires| expires > now)
    }
}

// The path a cookie has where it names none (RFC 6265 5.1.4).
fn folder(page: &str) -> &str {
    match page.rsplit_once('/') {
        Some((folder, _)) if folder.starts_with('/') => folder,
        Some(_) | None => "/",
    }
}

fn covers(cookie: &str, page: &str) -> bool {
    page.strip_prefix(cookie)
        .is_some_and(|rest| rest.is_empty() || cookie.ends_with('/') || rest.starts_with('/'))
}
