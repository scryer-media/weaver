// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which versions a publisher offers for this machine.
//
// Go publishes one JSON listing with every archive's SHA-256 and size.
// Python's builds name their latest release in a small JSON file, and that
// release carries one `SHA256SUMS` for all its archives, without sizes. No
// address is taken from an answer: each is built here from the version.

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::error::ListingError;
use crate::model::{Runtime, Version, number};
use crate::source::Source;

pub const GO_LISTING_URL: &str = "https://go.dev/dl/?mode=json";
const GO_DOWNLOAD_URL: &str = "https://go.dev/dl/";
pub const PYTHON_LATEST_URL: &str = "https://raw.githubusercontent.com/astral-sh/python-build-standalone/latest-release/latest-release.json";
const PYTHON_DOWNLOAD_URL: &str =
    "https://github.com/astral-sh/python-build-standalone/releases/download/";
// The one form of `latest-release.json` there is.
const PYTHON_LATEST_FORMAT: u32 = 1;

// The largest answers read, each many times what the publisher sends: about
// 23 KB, 240 bytes and 142 KB.
const GO_LISTING_LIMIT: u64 = 1024 * 1024;
const PYTHON_LATEST_LIMIT: u64 = 64 * 1024;
const PYTHON_SUMS_LIMIT: u64 = 4 * 1024 * 1024;

// One archive that can be installed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Release {
    pub version: Version,
    pub url: String,
    pub sha256: [u8; 32],
    // Its exact size, where the listing gives one.
    pub size: Option<u64>,
}

// The newest stable release of each line `runtime` has in `build`, its name
// for this machine: oldest line first and never empty.
pub(crate) async fn releases(
    source: &dyn Source,
    runtime: Runtime,
    build: &str,
) -> Result<Vec<Release>, ListingError> {
    match runtime {
        Runtime::Go => {
            let body = source.listing(GO_LISTING_URL, GO_LISTING_LIMIT).await?;
            go_releases(&body, build)
        }
        Runtime::Python => {
            let body = source
                .listing(PYTHON_LATEST_URL, PYTHON_LATEST_LIMIT)
                .await?;
            let tag = python_tag(&body)?;
            let url = python_sums_url(tag);
            let sums = source.listing(&url, PYTHON_SUMS_LIMIT).await?;
            python_releases(&sums, tag, build)
        }
    }
}

#[derive(Deserialize)]
struct GoRelease {
    version: String,
    stable: bool,
    files: Vec<GoFile>,
}

#[derive(Deserialize)]
struct GoFile {
    filename: String,
    sha256: String,
    size: u64,
    kind: GoFileKind,
}

#[derive(Deserialize, PartialEq, Eq)]
enum GoFileKind {
    #[serde(rename = "archive")]
    Archive,
    #[serde(other)]
    Other,
}

pub(crate) fn go_releases(body: &[u8], build: &str) -> Result<Vec<Release>, ListingError> {
    let listed: Vec<GoRelease> =
        weaver_json::from_slice(body).map_err(|_| ListingError::Malformed)?;
    let mut found = Vec::new();
    for release in listed.into_iter().filter(|release| release.stable) {
        let version: Version = release
            .version
            .strip_prefix("go")
            .and_then(|version| version.parse().ok())
            .ok_or(ListingError::Malformed)?;
        let name = format!("go{version}.{build}.tar.gz");
        let Some(file) = release
            .files
            .iter()
            .find(|file| file.kind == GoFileKind::Archive && file.filename == name)
        else {
            continue;
        };
        found.push(Release {
            version,
            url: format!("{GO_DOWNLOAD_URL}{name}"),
            sha256: sha256(&file.sha256)?,
            size: Some(file.size),
        });
    }
    newest_of_each_line(found)
}

#[derive(Deserialize)]
struct PythonLatest {
    version: u32,
    tag: String,
}

// The latest release, named by the date it was built.
pub(crate) fn python_tag(body: &[u8]) -> Result<u32, ListingError> {
    let latest: PythonLatest =
        weaver_json::from_slice(body).map_err(|_| ListingError::Malformed)?;
    if latest.version != PYTHON_LATEST_FORMAT {
        return Err(ListingError::UnknownFormat(latest.version));
    }
    number(&latest.tag).map_err(|_| ListingError::Malformed)
}

pub(crate) fn python_sums_url(tag: u32) -> String {
    format!("{PYTHON_DOWNLOAD_URL}{tag}/SHA256SUMS")
}

pub(crate) fn python_releases(
    body: &[u8],
    tag: u32,
    build: &str,
) -> Result<Vec<Release>, ListingError> {
    let text = std::str::from_utf8(body).map_err(|_| ListingError::Malformed)?;
    let ending = format!("-{build}-install_only_stripped.tar.gz");
    let mut found = Vec::new();
    for line in text.lines().filter(|line| !line.is_empty()) {
        let (digest, name) = line.split_once("  ").ok_or(ListingError::Malformed)?;
        let Some(version) = name
            .strip_prefix("cpython-")
            .and_then(|name| name.strip_suffix(&ending))
        else {
            continue;
        };
        // An alpha, beta or candidate (`3.16.0a3`) is no version here.
        let Ok(version) = version.parse::<Version>() else {
            continue;
        };
        if version.build != Some(tag) {
            return Err(ListingError::Malformed);
        }
        found.push(Release {
            version,
            url: format!("{PYTHON_DOWNLOAD_URL}{tag}/cpython-{version}{ending}")
                .replace('+', "%2B"),
            sha256: sha256(digest)?,
            size: None,
        });
    }
    newest_of_each_line(found)
}

fn sha256(text: &str) -> Result<[u8; 32], ListingError> {
    let mut digest = [0; 32];
    hex::decode_to_slice(text, &mut digest).map_err(|_| ListingError::Malformed)?;
    Ok(digest)
}

fn newest_of_each_line(found: Vec<Release>) -> Result<Vec<Release>, ListingError> {
    let mut lines = BTreeMap::<_, Release>::new();
    for release in found {
        let line = release.version.line();
        if lines
            .get(&line)
            .is_none_or(|held| held.version < release.version)
        {
            lines.insert(line, release);
        }
    }
    if lines.is_empty() {
        return Err(ListingError::NoRelease);
    }
    Ok(lines.into_values().collect())
}
