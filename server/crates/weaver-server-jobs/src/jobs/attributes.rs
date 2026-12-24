// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::error::{Refusal, RefusalReason};

pub const CLIENT_REQUEST_ID_ATTRIBUTE_KEY: &str = "__weaver_client_request_id";
pub const VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY: &str = "__weaver_validated_archive_password";
// Set on a history row whose job was submitted with a password. The password
// itself leaves with the active row; this keeps only that there was one.
pub const SUBMITTED_PASSWORD_ATTRIBUTE_KEY: &str = "__weaver_submitted_with_password";

// Set on a job reprocessed with no memory limit: a decode window over the
// profile's ceiling is lent from scratch, then RAM, for this job alone. It
// is kept with the job, so a restart or a restore keeps it, and a later
// reprocess sets it afresh or drops it.
pub const NO_MEMORY_LIMIT_ATTRIBUTE_KEY: &str = "__weaver_no_memory_limit";

// Whether a job's metadata asks for no memory limit.
pub fn no_memory_limit(metadata: &[(String, String)]) -> bool {
    metadata
        .iter()
        .any(|(key, value)| key == NO_MEMORY_LIMIT_ATTRIBUTE_KEY && value == "1")
}

// Set on a job that failed because a decode window was over the profile's
// ceiling under a policy that fails it, so a reprocess with no limit could
// finish it. A window over the machine itself would fail again, so it never
// sets this. A reprocess drops it.
pub const FAILED_FOR_MEMORY_ATTRIBUTE_KEY: &str = "__weaver_failed_for_memory";

// Set on an NZB job submitted with an existing directory of already-downloaded
// files to adopt before fetching missing ones from NNTP.
pub const EXISTING_DIR_ATTRIBUTE_KEY: &str = "__weaver_existing_dir";

// The existing directory a job's metadata asks to adopt files from, if any.
pub fn existing_dir(metadata: &[(String, String)]) -> Option<&str> {
    metadata
        .iter()
        .find(|(key, _)| key == EXISTING_DIR_ATTRIBUTE_KEY)
        .map(|(_, value)| value.as_str())
        .filter(|value| !value.trim().is_empty())
}

// Set on a torrent Weaver made on its own from another's files, in the queue
// and in history: an app that watches a category is told it apart from the
// one it is stored in.
pub const SET_APART_ATTRIBUTE_KEY: &str = "__weaver_set_apart";

// Whether a job's metadata says it is reported apart from its category.
pub fn set_apart(metadata: &[(String, String)]) -> bool {
    metadata
        .iter()
        .any(|(key, value)| key == SET_APART_ATTRIBUTE_KEY && value == "1")
}

// Says so in `metadata`, or that it is not.
pub fn record_set_apart(metadata: &mut Vec<(String, String)>, set_apart: bool) {
    metadata.retain(|(key, _)| key != SET_APART_ATTRIBUTE_KEY);
    if set_apart {
        metadata.push((SET_APART_ATTRIBUTE_KEY.to_owned(), "1".to_owned()));
    }
}

// Whether a job's metadata says it failed over the profile's ceiling.
pub fn failed_for_memory(metadata: &[(String, String)]) -> bool {
    metadata
        .iter()
        .any(|(key, value)| key == FAILED_FOR_MEMORY_ATTRIBUTE_KEY && value == "1")
}

// The attributes that speak for a job's password. A job started again from
// its history row is told its password afresh, so it never inherits these.
pub fn is_password_attribute_key(key: &str) -> bool {
    key == VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY || key == SUBMITTED_PASSWORD_ATTRIBUTE_KEY
}

// Whether a history row's job had a password, submitted or validated.
pub fn history_metadata_has_password(metadata: &[(String, String)]) -> bool {
    metadata
        .iter()
        .any(|(key, _)| is_password_attribute_key(key))
}

// The full release name of a history row: the name the History page shows
// and sorts by. It is stored on the row as `release_name`, so every write of
// a row's name or attributes sets it from this.
pub fn history_release_name(name: &str, metadata: &[(String, String)]) -> String {
    weaver_server_base::ingest::metadata::original_release_title(name, metadata)
}

// The stored columns a history row is sorted and searched by, from its name
// and attributes: `release_name` and `search_key`.
pub fn history_search_columns(name: &str, metadata: &[(String, String)]) -> (String, String) {
    let release_name = history_release_name(name, metadata);
    let display_title =
        weaver_server_base::ingest::naming::derive_release_name(Some(&release_name), Some(name));
    let mut key = String::new();
    for title in [display_title.as_str(), release_name.as_str(), name] {
        let normalized = normalize_history_search_text(title);
        if !normalized.is_empty() && !key.split('\n').any(|part| part == normalized) {
            if !key.is_empty() {
                key.push('\n');
            }
            key.push_str(&normalized);
        }
    }
    (release_name, key)
}

// A title or a search as the History search compares them: accents
// dropped, letters lowercased, and every run of dots, underscores, dashes
// and white space one space. "The.Movie.2024" and "the movie 2024" are the
// same text, and so are "Été" and "ete". A row keeps its titles one a line
// in `search_key`, and a search never holds a line break, so a match never
// spans two titles.
pub fn normalize_history_search_text(text: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    use unicode_normalization::char::is_combining_mark;

    let mut out = String::with_capacity(text.len());
    let mut space = false;
    for c in text.nfd().filter(|c| !is_combining_mark(*c)) {
        if c.is_whitespace() || matches!(c, '.' | '_' | '-') {
            space = !out.is_empty();
            continue;
        }
        if space {
            out.push(' ');
            space = false;
        }
        out.extend(c.to_lowercase());
    }
    out
}

// The parameter name clients use to hand over an archive password. Its
// value is a password, so it is never kept or listed as an attribute.
pub const UNPACK_PASSWORD_PARAMETER: &str = "*unpack:password";

// The keys an RSS job's item link and item id are kept under. A private
// tracker's link carries the passkey, and the id is often the link, so a
// usenet job keeps both encrypted, and only an admin reads them, through
// `Database::rss_link_attributes`. They are never a public attribute.
pub const RSS_LINK_ATTRIBUTE_KEYS: [&str; 2] = ["rss.item_url", "rss.item_id"];

// The pairs an RSS add appends for one item, over the feed's and rule's
// templates. Wherever they appear, whoever gave them, they do not count
// toward the client bounds below; they are held together to their own
// bound of `MAX_ATTRIBUTE_BYTES` of keys and values.
pub const RSS_ADDED_ATTRIBUTE_KEYS: [&str; 5] = [
    "rss.feed_id",
    "rss.feed_name",
    "rss.item_id",
    "rss.item_title",
    "rss.item_url",
];

// The most attributes one job holds, the longest key, and the most bytes of
// keys and values together, not counting Weaver's own keys or the keys in
// `RSS_ADDED_ATTRIBUTE_KEYS`. Those RSS keys are held to a second
// `MAX_ATTRIBUTE_BYTES` of their own, so a list is at most
// `MAX_ATTRIBUTES` pairs plus the five RSS pairs, and at most
// 2 * `MAX_ATTRIBUTE_BYTES` (128 KiB) of keys and values, besides Weaver's
// own keys.
pub const MAX_ATTRIBUTES: usize = 256;
pub const MAX_ATTRIBUTE_KEY_BYTES: usize = 256;
pub const MAX_ATTRIBUTE_BYTES: usize = 64 * 1024;

// The bound an attribute list went past.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttributeLimit {
    Count,
    KeyBytes,
    TotalBytes,
}

impl AttributeLimit {
    // The refusal's reason, stable for clients to decide on.
    pub const fn reason(self) -> RefusalReason {
        match self {
            Self::Count => RefusalReason::AttributeCount,
            Self::KeyBytes => RefusalReason::AttributeKeyBytes,
            Self::TotalBytes => RefusalReason::AttributeBytes,
        }
    }

    // Every bound refuses under the one code; the reason tells them apart.
    pub const fn code(self) -> AttributeRefusalCode {
        match self {
            Self::Count | Self::KeyBytes | Self::TotalBytes => AttributeRefusalCode::InvalidInput,
        }
    }
}

// The code a refused attribute list answers with. Stable, and part of the API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttributeRefusalCode {
    InvalidInput,
}

impl AttributeRefusalCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "INVALID_INPUT",
        }
    }
}

impl std::fmt::Display for AttributeLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count => write!(f, "a job holds at most {MAX_ATTRIBUTES} attributes"),
            Self::KeyBytes => write!(
                f,
                "an attribute key is at most {MAX_ATTRIBUTE_KEY_BYTES} bytes"
            ),
            Self::TotalBytes => write!(
                f,
                "a job's attribute keys and values are at most {MAX_ATTRIBUTE_BYTES} bytes together"
            ),
        }
    }
}

impl std::error::Error for AttributeLimit {}

impl From<AttributeLimit> for Refusal {
    // Refused as invalid input, with the limit under `reason`.
    fn from(limit: AttributeLimit) -> Self {
        let mut params = serde_json::Map::new();
        params.insert("reason".into(), limit.reason().as_str().into());
        Self {
            code: limit.code().as_str(),
            reason: Some(limit.reason()),
            message: limit.to_string(),
            params,
        }
    }
}

// Whether `key` is one Weaver keeps for itself.
pub fn is_weaver_attribute_key(key: &str) -> bool {
    let prefixed = |prefix: &str| {
        key.get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    };
    prefixed("weaver.") || prefixed("__weaver_")
}

// What a list measures against the bounds: the client part's pairs, longest
// key and total bytes, then the total bytes of the RSS add's keys.
fn attribute_measure<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> [usize; 4] {
    let mut measure = [0usize; 4];
    for (key, value) in pairs {
        if is_weaver_attribute_key(key) {
            continue;
        }
        if RSS_ADDED_ATTRIBUTE_KEYS.contains(&key) {
            measure[3] = measure[3]
                .saturating_add(key.len())
                .saturating_add(value.len());
            continue;
        }
        measure[0] += 1;
        measure[1] = measure[1].max(key.len());
        measure[2] = measure[2]
            .saturating_add(key.len())
            .saturating_add(value.len());
    }
    measure
}

const ATTRIBUTE_LIMITS: [(AttributeLimit, usize); 4] = [
    (AttributeLimit::Count, MAX_ATTRIBUTES),
    (AttributeLimit::KeyBytes, MAX_ATTRIBUTE_KEY_BYTES),
    (AttributeLimit::TotalBytes, MAX_ATTRIBUTE_BYTES),
    (AttributeLimit::TotalBytes, MAX_ATTRIBUTE_BYTES),
];

// The first bound `pairs` goes past, if any.
pub fn check_attribute_bounds<'a>(
    pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<(), AttributeLimit> {
    let measure = attribute_measure(pairs);
    match ATTRIBUTE_LIMITS
        .iter()
        .zip(measure)
        .find(|((_, max), value)| value > max)
    {
        Some(((limit, _), _)) => Err(*limit),
        None => Ok(()),
    }
}

// An edit from `before` to `after`: refused only when `after` is past a
// bound it grew on. A list stored past a bound before the bounds existed
// may still be edited down, or beside the bound it is past.
pub fn check_attribute_edit(
    before: &[(String, String)],
    after: &[(String, String)],
) -> Result<(), AttributeLimit> {
    let pairs = |list: &[(String, String)]| {
        attribute_measure(
            list.iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect::<Vec<_>>(),
        )
    };
    let (before, after) = (pairs(before), pairs(after));
    match ATTRIBUTE_LIMITS
        .iter()
        .enumerate()
        .find(|(at, (_, max))| after[*at] > *max && after[*at] > before[*at])
    {
        Some((_, (limit, _))) => Err(*limit),
        None => Ok(()),
    }
}

pub fn is_public_history_attribute_key(key: &str) -> bool {
    let key = key.trim().to_ascii_lowercase();
    !key.starts_with("weaver.")
        && !key.starts_with("__weaver_")
        && key != UNPACK_PASSWORD_PARAMETER
        && !RSS_LINK_ATTRIBUTE_KEYS.contains(&key.as_str())
}

// The pairs of `metadata` an RSS item's link and id are kept under, as
// stored: what a view carries to give an admin through
// `Database::rss_link_attributes`, never to show as they are.
pub fn rss_link_pairs(metadata: &[(String, String)]) -> Vec<(String, String)> {
    metadata
        .iter()
        .filter(|(key, _)| RSS_LINK_ATTRIBUTE_KEYS.contains(&key.as_str()))
        .cloned()
        .collect()
}

pub fn public_history_attributes(metadata: &[(String, String)]) -> Vec<(String, String)> {
    metadata
        .iter()
        .filter(|(key, _)| is_public_history_attribute_key(key))
        .cloned()
        .collect()
}

pub fn split_history_metadata(
    metadata: &[(String, String)],
) -> (Option<String>, Vec<(String, String)>) {
    let client_request_id = metadata
        .iter()
        .find(|(key, _)| key == CLIENT_REQUEST_ID_ATTRIBUTE_KEY)
        .map(|(_, value)| value.clone());
    (client_request_id, public_history_attributes(metadata))
}
