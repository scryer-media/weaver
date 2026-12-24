// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! How a job is named to a client: `SABnzbd_nzo_<job id>`.

use weaver_server_core::JobId;

use super::reply::ApiError;

const PREFIX: &str = "SABnzbd_nzo_";

// Most jobs one call names. A longer list is refused whole.
const MAX_IDS: usize = 10_000;

pub(super) fn show(id: JobId) -> String {
    format!("{PREFIX}{}", id.0)
}

// The job `text` names. Only the exact text `show` gives is an id.
pub(super) fn parse(text: &str) -> Option<JobId> {
    let id = JobId(text.strip_prefix(PREFIX)?.parse().ok()?);
    (show(id) == text).then_some(id)
}

// The parts of a comma list, trimmed, the empty ones left out.
pub(super) fn comma_list(text: &str) -> impl Iterator<Item = &str> {
    text.split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
}

// The ids named in a call's comma list, as sent: what does not parse is kept,
// since a reply may have to name it.
pub(super) fn named(text: &str) -> Result<Vec<&str>, ApiError> {
    let names: Vec<_> = comma_list(text).take(MAX_IDS + 1).collect();
    if names.len() > MAX_IDS {
        return Err(ApiError::TooManyItems);
    }
    Ok(names)
}
