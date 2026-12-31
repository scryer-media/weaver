// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The scripts of Weaver's own that make the pages of a site dark, at addresses
// that no site is ever asked for.

use std::borrow::Cow;

use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

use super::super::assets;
use super::address::COLORS;

// The library as the web's build has it.
const LIBRARY: &str = "i2p-colors/dark-reader.js";
// The library reads the site's sheets itself, from where the page has them.
pub(super) const START: &str = "DarkReader.setFetchMethod(window.fetch);\nDarkReader.enable({});\n";
// A pass lasts so long unused, and has addresses of its own.
const KEPT: &str = "private, max-age=43200, immutable";

// Where the library is read from: packed, or none where the web was built
// without it.
pub(super) type Library = fn() -> Option<Cow<'static, [u8]>>;

pub(super) fn built() -> Option<Cow<'static, [u8]>> {
    assets::packed(LIBRARY)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Script {
    Library,
    // What starts it.
    Start,
}

impl Script {
    // In the order that a page loads them.
    pub(super) const ALL: [Self; 2] = [Self::Library, Self::Start];

    fn name(self) -> &'static str {
        match self {
            Self::Library => "dark.js",
            Self::Start => "dark-start.js",
        }
    }

    // Beneath the root of a framed site.
    pub(super) fn path(self) -> String {
        format!("{COLORS}/{}", self.name())
    }

    // `given` is what follows [`COLORS`] in an address.
    fn at(given: &str) -> Option<Self> {
        let name = given.strip_prefix('/')?;
        Self::ALL.into_iter().find(|script| script.name() == name)
    }
}

// What is at `given` for a page that the library is for.
pub(super) async fn answer(
    library: Library,
    given: &str,
    method: &Method,
    headers: &HeaderMap,
) -> Response {
    let reads = matches!(*method, Method::GET | Method::HEAD);
    let mut response = match Script::at(given).filter(|_| reads) {
        Some(Script::Library) => match library() {
            Some(packed) => assets::packed_response(LIBRARY, packed, headers).await,
            None => return StatusCode::NOT_FOUND.into_response(),
        },
        Some(Script::Start) => START.into_response(),
        None => return StatusCode::NOT_FOUND.into_response(),
    };
    if response.status() == StatusCode::OK {
        for (name, value) in [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, KEPT),
        ] {
            let headers = response.headers_mut();
            headers.insert(name, HeaderValue::from_static(value));
        }
    }
    response
}
