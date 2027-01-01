// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The v1 address book of I2P site names: the names a public registry gives
//! and the `.b32.i2p` name of each. It is signed as the starter lists are,
//! in the form it is fetched in, and is bounded before it is parsed.

use super::format::{Bounded, Fields};
use super::{Failure, Release, verify};
use serde::Deserialize;
use std::borrow::Cow;
use std::io::Read;
use weaver_server_db::persistence::i2p::{BOOK_B32_LEN, BookEntry, MAX_BOOK_NAMES, canonical};
use weaver_tunnel::i2p::base32_decode_hash;

/// The most bytes a book has once read.
pub const MAX_BOOK_BYTES: usize = 16 * 1024 * 1024;
/// The most bytes a compressed book has.
pub const MAX_BOOK_FILE_BYTES: usize = 8 * 1024 * 1024;
/// The largest window a compressed book may ask its reader to hold: 16 MiB.
const MAX_WINDOW_LOG: u32 = 24;

/// The forms a book is published in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookForm {
    Zstd,
    Json,
}

// What tells a version this build does not read from a damaged file.
#[derive(Deserialize)]
struct Version {
    version: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document<'a> {
    #[serde(rename = "version")]
    _version: u64,
    #[serde(borrow)]
    names: Bounded<Fields<Entry<'a>>, MAX_BOOK_NAMES>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    #[serde(borrow)]
    b32: Cow<'a, str>,
}

/// The names of `file`, the book of `release` in `form`, once `bundle` shows
/// that release signed it.
pub async fn read_book(
    release: Release,
    form: BookForm,
    file: Vec<u8>,
    bundle: Vec<u8>,
) -> Result<Vec<BookEntry>, Failure> {
    verify(file.clone(), bundle, release).await?;
    tokio::task::spawn_blocking(move || match form {
        BookForm::Zstd => entries(&unpacked(&file)?),
        BookForm::Json => entries(&file),
    })
    .await
    .map_err(|_| Failure::Malformed)?
}

// The JSON a compressed book holds, read no further than a book goes.
fn unpacked(file: &[u8]) -> Result<Vec<u8>, Failure> {
    let read = || -> std::io::Result<Vec<u8>> {
        let mut decoder = zstd::stream::read::Decoder::new(file)?;
        decoder.window_log_max(MAX_WINDOW_LOG)?;
        let mut json = Vec::new();
        decoder
            .take(MAX_BOOK_BYTES as u64 + 1)
            .read_to_end(&mut json)?;
        Ok(json)
    };
    read().map_err(|_| Failure::Malformed)
}

fn entries(json: &[u8]) -> Result<Vec<BookEntry>, Failure> {
    if json.len() > MAX_BOOK_BYTES {
        return Err(Failure::Malformed);
    }
    let json = std::str::from_utf8(json).map_err(|_| Failure::Malformed)?;
    if !json.trim_start().starts_with('{') {
        return Err(Failure::Malformed);
    }
    let Version { version } = weaver_json::from_str(json).map_err(|_| Failure::Malformed)?;
    if version != 1 {
        return Err(Failure::UnknownVersion);
    }
    let book: Document<'_> = weaver_json::from_str(json).map_err(|_| Failure::Malformed)?;
    let mut entries = Vec::with_capacity(book.names.0.len());
    for Fields(Entry { name, b32 }) in book.names.0 {
        // A release writes each name as it is looked up.
        if canonical(&name).ok().as_deref() != Some(&*name)
            || b32.len() != BOOK_B32_LEN
            || b32.bytes().any(|byte| byte.is_ascii_uppercase())
            || base32_decode_hash(&b32).is_none()
        {
            return Err(Failure::Malformed);
        }
        entries.push(BookEntry {
            name: name.into_owned(),
            b32: b32.into_owned(),
        });
    }
    entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    if entries
        .array_windows()
        .any(|[one, next]| one.name == next.name)
    {
        return Err(Failure::Malformed);
    }
    Ok(entries)
}

#[cfg(test)]
#[path = "book_tests.rs"]
mod tests;
