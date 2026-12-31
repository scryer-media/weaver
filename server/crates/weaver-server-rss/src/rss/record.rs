// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::store_fault::StoreFault;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RssRuleAction {
    Accept,
    Reject,
    /// An item is a cross-seed of a torrent held here, or nothing.
    Match,
}

impl RssRuleAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::Reject => "reject",
            Self::Match => "match",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StateError> {
        match value {
            "accept" => Ok(Self::Accept),
            "reject" => Ok(Self::Reject),
            "match" => Ok(Self::Match),
            other => Err(StateError::Database(StoreFault::UnknownRssAction(
                other.to_owned(),
            ))),
        }
    }
}

/// What a feed's item was judged, as its seen row keeps it and the API
/// sends it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RssSeenDecision {
    /// A rule accepted it: a preview's judgement, and a poll's of an item
    /// whose .torrent is kept to be made a cross-seed. What any other accept
    /// came to is what a poll records.
    Accepted,
    Rejected,
    /// No rule took it, or one already holds it.
    Ignored,
    /// It became a job.
    Submitted,
    /// Adding it failed.
    Error,
    /// A torrent held while torrents are off, in place of a decision: not
    /// seen, it is judged anew once torrents are on. Matched as a literal in
    /// SQL, where the index on held items serves it.
    Waiting,
    /// A stored word this build does not know, kept as it reads.
    Other(String),
}

impl RssSeenDecision {
    pub const KNOWN: [Self; 6] = [
        Self::Accepted,
        Self::Rejected,
        Self::Ignored,
        Self::Submitted,
        Self::Error,
        Self::Waiting,
    ];

    pub fn as_str(&self) -> &str {
        match self {
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Ignored => "ignored",
            Self::Submitted => "submitted",
            Self::Error => "error",
            Self::Waiting => "waiting",
            Self::Other(word) => word,
        }
    }

    /// The decision `value` names; a word no decision is stays as it is.
    pub fn parse(value: &str) -> Self {
        Self::KNOWN
            .into_iter()
            .find(|decision| decision.as_str() == value)
            .unwrap_or_else(|| Self::Other(value.to_owned()))
    }
}

/// Why no answer came to a feed's last poll, as its row keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedFetchFault {
    /// The feed's route is closed or down.
    NoRoute,
    /// The routes were being changed.
    RoutesChanging,
    /// Its name does not resolve.
    Resolve,
    /// Its address is not one Weaver may ask.
    AddressRefused,
    Tls,
    TimedOut,
    Connection,
    /// Its URL, or one it redirects to, cannot be asked.
    Url,
    /// It, or an address it redirects to, is an I2P host, and the route does
    /// not end at an I2P proxy.
    I2pHostOffI2p,
    /// The route ends at an I2P proxy, and it, or an address it redirects to,
    /// is no I2P host.
    OtherHostOnI2p,
    /// It, or an address it redirects to, is an I2P host asked over https.
    HttpsOnI2p,
    /// What it answered is no feed.
    NotAFeed,
    /// It answered with a status that is no success.
    HttpStatus,
    /// Its answer was not read to its end, or is too large.
    Unread,
    /// A secret its URL or password names cannot be used.
    Secret,
    /// One of its feed scripts failed.
    Script,
    /// Weaver's own store did not answer.
    Storage,
    /// A cause with no code of its own, or a code this build does not know.
    Unknown,
}

impl FeedFetchFault {
    pub const ALL: [Self; 18] = [
        Self::NoRoute,
        Self::RoutesChanging,
        Self::Resolve,
        Self::AddressRefused,
        Self::Tls,
        Self::TimedOut,
        Self::Connection,
        Self::Url,
        Self::I2pHostOffI2p,
        Self::OtherHostOnI2p,
        Self::HttpsOnI2p,
        Self::NotAFeed,
        Self::HttpStatus,
        Self::Unread,
        Self::Secret,
        Self::Script,
        Self::Storage,
        Self::Unknown,
    ];

    /// Its stored form.
    pub const fn code(self) -> &'static str {
        match self {
            Self::NoRoute => "no_route",
            Self::RoutesChanging => "routes_changing",
            Self::Resolve => "resolve",
            Self::AddressRefused => "address_refused",
            Self::Tls => "tls",
            Self::TimedOut => "timed_out",
            Self::Connection => "connection",
            Self::Url => "url",
            Self::I2pHostOffI2p => "i2p_host_off_i2p",
            Self::OtherHostOnI2p => "other_host_on_i2p",
            Self::HttpsOnI2p => "https_on_i2p",
            Self::NotAFeed => "not_a_feed",
            Self::HttpStatus => "http_status",
            Self::Unread => "unread",
            Self::Secret => "secret",
            Self::Script => "script",
            Self::Storage => "storage",
            Self::Unknown => "unknown",
        }
    }

    /// The fault stored as `code`.
    pub fn of_code(code: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|fault| fault.code() == code)
            .unwrap_or(Self::Unknown)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RssFeedRow {
    // Ids of the feed instances attached to this feed, in the order they run.
    pub scripts: Vec<String>,
    pub id: u32,
    pub name: String,
    pub url: String,
    pub enabled: bool,
    pub poll_interval_secs: u32,
    pub username: Option<String>,
    pub password: Option<String>,
    pub default_category: Option<String>,
    pub default_metadata: Vec<(String, String)>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub last_polled_at: Option<i64>,
    pub last_success_at: Option<i64>,
    pub last_error: Option<String>,
    /// Why the last poll got no answer, when it was for the route, the
    /// Why the last poll failed; none when it did not.
    pub last_fault: Option<FeedFetchFault>,
    pub consecutive_failures: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RssRuleRow {
    pub id: u32,
    pub feed_id: u32,
    pub sort_order: i32,
    pub enabled: bool,
    pub action: RssRuleAction,
    pub title_regex: Option<String>,
    pub item_categories: Vec<String>,
    pub min_size_bytes: Option<u64>,
    pub max_size_bytes: Option<u64>,
    pub category_override: Option<String>,
    pub metadata: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RssSeenItemRow {
    pub feed_id: u32,
    pub item_id: String,
    pub item_title: String,
    pub published_at: Option<i64>,
    pub size_bytes: Option<u64>,
    pub decision: RssSeenDecision,
    pub seen_at: i64,
    pub job_id: Option<u64>,
    pub item_url: Option<String>,
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_stored_feed_fault_reads_back_as_itself() {
        for fault in FeedFetchFault::ALL {
            assert_eq!(FeedFetchFault::of_code(fault.code()), fault);
        }
        assert_eq!(
            FeedFetchFault::of_code("a_later_builds"),
            FeedFetchFault::Unknown
        );
    }
}
