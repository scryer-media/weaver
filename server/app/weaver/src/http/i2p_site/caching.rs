// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a browser may keep of a site's answer.

use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};

use super::Kind;

// The headers that say so. A page is asked for each time it is shown, and so
// is an answer that is no file. A file is kept as long as its site lets it
// be, by the browser alone: what is between it and Weaver keeps nothing.
pub(super) fn headers(
    kind: Kind,
    method: &Method,
    status: StatusCode,
    site: &HeaderMap,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let whole = match kind {
        Kind::Page => None,
        // It is not the one the site tells apart by its tag.
        Kind::Style => Some(false),
        Kind::Torrent | Kind::Other => Some(true),
    };
    let kept = *method == Method::GET
        && matches!(
            status,
            StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::NOT_MODIFIED
        );
    let Some(whole) = whole.filter(|_| kept) else {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return headers;
    };
    headers.insert(header::CACHE_CONTROL, control(site));
    let mut pass = |name: HeaderName| {
        for value in site.get_all(&name) {
            headers.append(name.clone(), value.clone());
        }
    };
    pass(header::EXPIRES);
    pass(header::LAST_MODIFIED);
    pass(header::VARY);
    if whole {
        pass(header::ETAG);
    }
    headers
}

// How a browser may show again an answer it keeps.
#[derive(Clone, Copy)]
enum Reuse {
    // As the site's own cache control has it.
    AsSiteSays,
    // Once the site has been asked whether it still holds.
    Checked,
}

impl Reuse {
    fn of(site: &HeaderMap) -> Self {
        // Weaver holds the site's cookies, so that a browser cannot tell when
        // they change.
        let by_cookie = site.get_all(header::VARY).iter().any(|value| {
            value.to_str().map_or(true, |value| {
                directives(value).any(|name| name == "*" || name.eq_ignore_ascii_case("cookie"))
            })
        });
        // What a site says in place of a cache control, never beside one.
        let old = !site.contains_key(header::CACHE_CONTROL)
            && site.get_all(header::PRAGMA).iter().any(|value| {
                value
                    .to_str()
                    .is_ok_and(|value| directives(value).any(|given| is(given, "no-cache")))
            });
        if by_cookie || old {
            Self::Checked
        } else {
            Self::AsSiteSays
        }
    }
}

// The site's own cache control, for the browser alone.
fn control(site: &HeaderMap) -> HeaderValue {
    let no_store = HeaderValue::from_static("no-store");
    let mut given = vec!["private"];
    for value in site.get_all(header::CACHE_CONTROL) {
        let Ok(value) = value.to_str() else {
            return no_store;
        };
        given.extend(
            directives(value).filter(|given| !is(given, "public") && !is(given, "private")),
        );
    }
    match Reuse::of(site) {
        Reuse::AsSiteSays => {}
        Reuse::Checked => {
            if !given
                .iter()
                .any(|given| given.eq_ignore_ascii_case("no-cache"))
            {
                given.push("no-cache");
            }
        }
    }
    HeaderValue::try_from(given.join(", ")).unwrap_or(no_store)
}

fn is(directive: &str, name: &str) -> bool {
    let (given, _) = directive.split_once('=').unwrap_or((directive, ""));
    given.trim().eq_ignore_ascii_case(name)
}

// The directives of a cache control. A comma between quotes parts none.
fn directives(value: &str) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    value
        .split(move |c: char| {
            quoted ^= c == '"';
            c == ',' && !quoted
        })
        .map(str::trim)
        .filter(|directive| !directive.is_empty())
}
