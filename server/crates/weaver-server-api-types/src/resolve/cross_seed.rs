// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::resolve::paging::{DEFAULT_TORRENT_PAGE, MAX_TORRENT_PAGE};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use graphql_turbo::Result;
use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_core::refusal_code::RefusalCode;

pub fn bad_cursor() -> graphql_turbo::Error {
    graphql_error(
        RefusalCode::CursorInvalid,
        "the cursor is not one of this list's",
    )
}

// The list a cursor is one of, as the cursor names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorList {
    Made,
    Snatches,
}

impl CursorList {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Made => "cross",
            Self::Snatches => "snatch",
        }
    }
}

// The parts of a cursor of `list`.
pub fn cursor_parts<const N: usize>(cursor: &str, list: CursorList) -> Result<[String; N]> {
    let decoded = URL_SAFE_NO_PAD.decode(cursor).map_err(|_| bad_cursor())?;
    let decoded = String::from_utf8(decoded).map_err(|_| bad_cursor())?;
    let mut parts = decoded.split(':').map(str::to_owned);
    if parts.next().as_deref() != Some(list.as_str()) {
        return Err(bad_cursor());
    }
    let parts: Vec<_> = parts.collect();
    parts.try_into().map_err(|_| bad_cursor())
}

pub fn page_limit(first: Option<u32>) -> usize {
    first
        .map_or(DEFAULT_TORRENT_PAGE, |first| first as usize)
        .min(MAX_TORRENT_PAGE)
}
