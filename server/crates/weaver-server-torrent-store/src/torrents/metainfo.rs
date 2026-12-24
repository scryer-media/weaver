// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use weaver_torrent::core::InfoHashes;
use weaver_torrent::{NamedBy, TorrentVersion, WebSeed, WebSeedKind, torrent_from_bytes};

use super::admission::Manifest;
use super::fault::Shared;
use super::layout::{LayoutError, PieceLayout, layout_of};
use super::model::TrackerEntry;

// A tracker the torrent's metainfo names.
pub fn tracker(tier: u32, url: &[u8]) -> Option<TrackerEntry> {
    let url = std::str::from_utf8(url).ok()?.trim();
    (!url.is_empty()).then(|| TrackerEntry {
        tier,
        url: url.to_owned(),
        named_by: NamedBy::Torrent,
    })
}

// A torrent's metainfo, read.
pub struct Parsed {
    pub hashes: InfoHashes,
    pub manifest: Manifest,
    pub layout: Arc<PieceLayout>,
    pub private: bool,
    // The metainfo names a CA its peers' certificates are signed by.
    pub ssl: bool,
    pub trackers: Vec<TrackerEntry>,
    pub total: u64,
    pub about: About,
}

// What a torrent's metainfo says of where it came from.
#[derive(Debug, Clone, Default)]
pub struct About {
    pub version: Option<TorrentVersion>,
    pub created_by: Option<String>,
    pub created_at_ms: Option<i64>,
    pub comment: Option<String>,
}

fn text(bytes: Option<&[u8]>) -> Option<String> {
    let text = String::from_utf8_lossy(bytes?).trim().to_owned();
    (!text.is_empty()).then_some(text)
}

// Whether a torrent of this metainfo reads as private: what a restore of
// it reads, false for a metainfo that does not read.
pub fn metainfo_is_private(bytes: &[u8]) -> bool {
    parse(bytes).is_ok_and(|parsed| parsed.private)
}

/// Why bytes are not a torrent.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum MetainfoFault {
    #[error("not a torrent: {0}")]
    Unread(Shared<weaver_torrent::core::Error>),
    #[error("not a torrent: {0}")]
    Layout(Shared<LayoutError>),
}

impl From<weaver_torrent::core::Error> for MetainfoFault {
    fn from(error: weaver_torrent::core::Error) -> Self {
        Self::Unread(error.into())
    }
}

impl From<LayoutError> for MetainfoFault {
    fn from(error: LayoutError) -> Self {
        Self::Layout(error.into())
    }
}

pub fn parse(bytes: &[u8]) -> Result<Parsed, MetainfoFault> {
    let metainfo = torrent_from_bytes(bytes)?;
    let info = metainfo.info.data.validate()?;
    let layout = Arc::new(layout_of(&info)?);
    let name = info.name().map_or_default(|name| name.into_owned());
    let mut trackers: Vec<TrackerEntry> = metainfo
        .announce_list
        .iter()
        .enumerate()
        .flat_map(|(tier, urls)| {
            urls.iter()
                .filter_map(move |url| tracker(tier as u32, url.as_ref()))
        })
        .collect();
    if trackers.is_empty() {
        trackers.extend(
            metainfo
                .announce
                .as_ref()
                .and_then(|url| tracker(0, url.as_ref())),
        );
    }
    Ok(Parsed {
        hashes: metainfo.info_hashes,
        manifest: Manifest {
            name,
            single_file: info.is_single_file(),
            paths: layout
                .files()
                .filter(|file| !file.padding)
                .map(|file| file.name.clone())
                .collect(),
        },
        total: layout
            .files()
            .filter(|file| !file.padding)
            .map(|file| file.length)
            .sum(),
        private: info.info().private,
        ssl: info.info().ssl_cert.is_some(),
        layout,
        trackers,
        about: About {
            version: Some(info.version()),
            created_by: text(metainfo.created_by.as_ref().map(|by| by.as_ref())),
            created_at_ms: metainfo
                .creation_date
                .and_then(|secs| i64::try_from(secs).ok())
                .and_then(|secs| secs.checked_mul(1000)),
            comment: text(metainfo.comment.as_ref().map(|comment| comment.as_ref())),
        },
    })
}

// The metainfo a magnet's fetch gave, with the web seeds the link named
// (`ws`, in `added`) written into its BEP 19 `url-list` beside the info
// dict: it is stored, sealed, with them, and a restart reads them back from
// it (libtorrent keeps a magnet's `url_seeds` with the torrent it makes).
// As `with_web_seeds_edited` writes them, nothing taken out.
pub fn with_web_seeds(metainfo: Bytes, added: &[WebSeed]) -> Bytes {
    with_web_seeds_edited(metainfo, &[], added)
}

// The metainfo with `removed` taken out of its BEP 19 `url-list` and then
// `added` put in, in one rewrite (libtorrent `torrent::remove_web_seed`,
// `add_web_seed`). The list holds the URLs it held but those removed, then
// each added one it lacks, in order, each once. A URL is removed when it
// is the one listed, or reads as the same URL. Only the `url-list` value
// changes: every other byte, the info dict's among them, is written back as
// read, so the info hash is the torrent's. A list left empty takes the key
// out, so an add undone gives back the bytes it began from; one URL where
// the metainfo wrote one string stays a string, and a string given a
// second URL is a list from then on. The metainfo comes back as it was
// when the list would not change,
// when its root does not parse, or when the rewrite would pass what any
// torrent file may hold (`torrent_from_bytes`: `MAX_TORRENT_FILE_BYTES`,
// `MAX_TORRENT_TOKENS`).
pub fn with_web_seeds_edited(metainfo: Bytes, removed: &[String], added: &[WebSeed]) -> Bytes {
    match try_web_seeds_edited(&metainfo, removed, added) {
        Ok(Some(out)) => out,
        Ok(None) => metainfo,
        Err(WouldNotHold) => {
            tracing::warn!(
                removed = removed.len(),
                added = added.len(),
                "a torrent's web seeds were not changed: its metainfo would not hold them"
            );
            metainfo
        }
    }
}

/// A metainfo rewrite that would pass what any torrent file may hold
/// (`MAX_TORRENT_FILE_BYTES`, `MAX_TORRENT_TOKENS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WouldNotHold;

// As `with_web_seeds_edited`: the rewritten metainfo, None when it would
// not change or its root does not parse, and `WouldNotHold` when the
// rewrite would pass what any torrent file may hold.
pub fn try_web_seeds_edited(
    metainfo: &Bytes,
    removed: &[String],
    added: &[WebSeed],
) -> Result<Option<Bytes>, WouldNotHold> {
    let added: Vec<&[u8]> = added
        .iter()
        .filter(|seed| seed.kind == WebSeedKind::Url && !seed.url.is_empty())
        .map(|seed| seed.url.as_bytes())
        .collect();
    if added.is_empty() && removed.is_empty() {
        return Ok(None);
    }
    let Some((listed, string)) = url_list(metainfo) else {
        return Ok(None);
    };
    let same = |url: &[u8], named: &str| {
        url == named.as_bytes()
            || std::str::from_utf8(url).is_ok_and(|url| same_web_seed_url(url, named))
    };
    let mut next: Vec<&[u8]> = listed
        .iter()
        .copied()
        .filter(|url| !removed.iter().any(|named| same(url, named)))
        .collect();
    for url in added {
        if !next.contains(&url) {
            next.push(url);
        }
    }
    if next == listed {
        return Ok(None);
    }
    let mut value = Vec::new();
    let bencode = |url: &[u8], value: &mut Vec<u8>| {
        value.extend_from_slice(format!("{}:", url.len()).as_bytes());
        value.extend_from_slice(url);
    };
    match next.as_slice() {
        [] => {}
        [url] if string => bencode(url, &mut value),
        urls => {
            value.push(b'l');
            for url in urls {
                bencode(url, &mut value);
            }
            value.push(b'e');
        }
    }
    with_root_value(
        metainfo,
        b"url-list",
        (!value.is_empty()).then_some(&value[..]),
    )
    .filter(|out| torrent_from_bytes(out).is_ok())
    .map(|out| Some(Bytes::from(out)))
    .ok_or(WouldNotHold)
}

// The URLs of the metainfo's BEP 19 `url-list`, each once and none empty,
// as written, and whether it was written as one string; None when the
// root dictionary does not parse.
pub fn url_list(metainfo: &[u8]) -> Option<(Vec<&[u8]>, bool)> {
    if metainfo.first() != Some(&b'd') {
        return None;
    }
    let mut at = 1;
    while *metainfo.get(at)? != b'e' {
        let (key, value_at) = bencoded_string(metainfo, at)?;
        let value_end = bencoded_end(metainfo, value_at)?;
        if key == b"url-list" {
            let value = &metainfo[value_at..value_end];
            let mut urls: Vec<&[u8]> = Vec::new();
            let mut seen = HashSet::new();
            if let Some((url, end)) = bencoded_string(value, 0)
                && end == value.len()
            {
                if !url.is_empty() {
                    urls.push(url);
                }
                return Some((urls, true));
            }
            if value.first() == Some(&b'l') {
                let mut at = 1;
                while let Some(&next) = value.get(at)
                    && next != b'e'
                {
                    let end = bencoded_end(value, at)?;
                    if let Some((url, _)) = bencoded_string(value, at)
                        && !url.is_empty()
                        && seen.insert(url)
                    {
                        urls.push(url);
                    }
                    at = end;
                }
            }
            return Some((urls, false));
        }
        at = value_end;
    }
    Some((Vec::new(), false))
}

// Whether two web seed URLs name the same seed: the same text, or the same
// URL once each is read as `tracker_url` reads it.
pub fn same_web_seed_url(left: &str, right: &str) -> bool {
    left == right
        || weaver_torrent::tracker_url(left)
            .ok()
            .zip(weaver_torrent::tracker_url(right).ok())
            .is_some_and(|(left, right)| left == right)
}

// The metainfo with its root dictionary's `key` given `value`, or taken out
// for None: every other byte is as read, and a key it lacked goes where
// the sorted keys put it. None when the root dictionary does not parse.
fn with_root_value(metainfo: &[u8], key: &[u8], value: Option<&[u8]>) -> Option<Vec<u8>> {
    if metainfo.first() != Some(&b'd') {
        return None;
    }
    let mut out = Vec::with_capacity(metainfo.len() + value.map_or(0, <[u8]>::len) + 16);
    let mut pending = value;
    let put = |out: &mut Vec<u8>, value: &[u8]| {
        out.extend_from_slice(format!("{}:", key.len()).as_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(value);
    };
    out.push(b'd');
    let mut at = 1;
    while *metainfo.get(at)? != b'e' {
        let (read, value_at) = bencoded_string(metainfo, at)?;
        let value_end = bencoded_end(metainfo, value_at)?;
        if read >= key
            && let Some(value) = pending.take()
        {
            put(&mut out, value);
        }
        if read != key {
            out.extend_from_slice(&metainfo[at..value_end]);
        }
        at = value_end;
    }
    if let Some(value) = pending {
        put(&mut out, value);
    }
    out.push(b'e');
    out.extend_from_slice(&metainfo[at + 1..]);
    Some(out)
}

// The metainfo with its web seeds' (BEP 19 `url-list`, BEP 17
// `httpseeds`) user names, passwords, queries and fragments taken out, and
// a URL that does not parse left out. Every other byte is as added, so its
// info hash is the torrent's, and bytes after the root dictionary, which
// the add ignored, follow it unchanged. None when the root dictionary does
// not parse.
//
// The web seed's path stays in this export for every caller, on purpose:
// the operator ruled on 2026-11-17 that user name, password, query and
// fragment are stripped and the path is kept. Do not strip the path or
// raise this again.
pub fn without_web_seed_secrets(metainfo: &[u8]) -> Option<Vec<u8>> {
    if metainfo.first() != Some(&b'd') {
        return None;
    }
    let mut out = Vec::with_capacity(metainfo.len());
    out.push(b'd');
    let mut at = 1;
    while *metainfo.get(at)? != b'e' {
        let (key, value_at) = bencoded_string(metainfo, at)?;
        let value_end = bencoded_end(metainfo, value_at)?;
        out.extend_from_slice(&metainfo[at..value_at]);
        let value = &metainfo[value_at..value_end];
        if key == b"url-list" || key == b"httpseeds" {
            out.extend_from_slice(&web_seeds_without_secrets(value));
        } else {
            out.extend_from_slice(value);
        }
        at = value_end;
    }
    out.push(b'e');
    out.extend_from_slice(&metainfo[at + 1..]);
    Some(out)
}

// A web seed value as `without_web_seed_secrets` gives it: one URL stays
// one string, a list stays a list of the URLs in it, and anything else is
// an empty list.
fn web_seeds_without_secrets(value: &[u8]) -> Vec<u8> {
    fn bencoded(url: &str, out: &mut Vec<u8>) {
        out.extend_from_slice(format!("{}:", url.len()).as_bytes());
        out.extend_from_slice(url.as_bytes());
    }
    fn without_secrets(url: &[u8]) -> Option<String> {
        web_seed_without_secrets(std::str::from_utf8(url).ok()?)
    }
    let mut out = Vec::new();
    if let Some((url, end)) = bencoded_string(value, 0)
        && end == value.len()
    {
        bencoded(&without_secrets(url).unwrap_or_default(), &mut out);
        return out;
    }
    out.push(b'l');
    if value.first() == Some(&b'l') {
        let mut at = 1;
        while let Some(&next) = value.get(at)
            && next != b'e'
        {
            let Some(end) = bencoded_end(value, at) else {
                break;
            };
            if let Some((url, _)) = bencoded_string(value, at)
                && let Some(url) = without_secrets(url)
            {
                bencoded(&url, &mut out);
            }
            at = end;
        }
    }
    out.push(b'e');
    out
}

// The bytes of the bencoded string at `at`, and where it ends.
fn bencoded_string(buf: &[u8], at: usize) -> Option<(&[u8], usize)> {
    let colon = at
        + buf
            .get(at..)?
            .iter()
            .take(21)
            .position(|&byte| byte == b':')?;
    let digits = &buf[at..colon];
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let length: usize = std::str::from_utf8(digits).ok()?.parse().ok()?;
    let end = (colon + 1).checked_add(length)?;
    Some((buf.get(colon + 1..end)?, end))
}

// Where the bencoded value at `at` ends, its lists and dictionaries walked
// without recursion and no deeper than `DEPTH`.
fn bencoded_end(buf: &[u8], mut at: usize) -> Option<usize> {
    const DEPTH: usize = 64;
    let mut depth = 0usize;
    loop {
        match *buf.get(at)? {
            b'i' => at += 2 + buf.get(at + 1..)?.iter().position(|&byte| byte == b'e')?,
            b'l' | b'd' if depth < DEPTH => {
                depth += 1;
                at += 1;
                continue;
            }
            b'e' if depth > 0 => {
                depth -= 1;
                at += 1;
            }
            b'0'..=b'9' => at = bencoded_string(buf, at)?.1,
            _ => return None,
        }
        if depth == 0 {
            return Some(at);
        }
    }
}

// A web seed URL without its user name, password, query and fragment, as
// `without_web_seed_secrets` gives it, read as `tracker_url` reads it;
// None for one that does not parse.
pub fn web_seed_without_secrets(url: &str) -> Option<String> {
    let mut url = weaver_torrent::tracker_url(url).ok()?;
    url.set_username("").ok()?;
    url.set_password(None).ok()?;
    url.set_query(None);
    url.set_fragment(None);
    Some(url.into())
}
