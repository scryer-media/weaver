// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent job's saved state: the files its source held when the job was
// made, each one's path, length and change time. A run lists the source
// again and refuses one that differs. Stored as JSON under its own format
// tag; the upload store bounds its size.

use serde::{Deserialize, Serialize};
use weaver_torrent::create::Listing;

// The `plan_format` a torrent job's state is stored under.
pub(crate) const SNAPSHOT_FORMAT: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SnapFile {
    path: Vec<String>,
    length: u64,
    modified_ms: Option<i64>,
}

pub(crate) fn of(listing: &Listing) -> Vec<SnapFile> {
    listing
        .files
        .iter()
        .map(|file| SnapFile {
            path: file.path.clone(),
            length: file.length,
            modified_ms: file.modified_ms,
        })
        .collect()
}

pub(crate) fn encode(listing: &Listing) -> Vec<u8> {
    serde_json::to_vec(&of(listing)).unwrap_or_default()
}

pub(crate) fn decode(format: i64, bytes: &[u8]) -> Result<Vec<SnapFile>, String> {
    if format != i64::from(SNAPSHOT_FORMAT) {
        return Err(format!("torrent job state format {format} is not known"));
    }
    serde_json::from_slice(bytes).map_err(|error| error.to_string())
}
