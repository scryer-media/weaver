// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::types::{MetadataEntry, MetadataInput};
use crate::post_processing::types::SecretRefGql;
use crate::proxies::{RoutingPolicyGql, RoutingStatus};
use crate::resolve::routes::{policy_for, status_for};
use graphql_turbo::{ComplexObject, Context, Enum, InputObject, Result, SimpleObject};
use weaver_server_api_core::observability::spawn_blocking_db;
use weaver_server_core::Database;
use weaver_server_core::proxies::{Consumer, ProxiesPersistenceQueries};
use weaver_server_core::rss::feed_secrets::FeedLinks;
use weaver_server_core::rss::{FeedFetchFault, RssSeenDecision};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum RssRuleActionGql {
    Accept,
    Reject,
    Match,
}

impl From<weaver_server_core::RssRuleAction> for RssRuleActionGql {
    fn from(value: weaver_server_core::RssRuleAction) -> Self {
        match value {
            weaver_server_core::RssRuleAction::Accept => Self::Accept,
            weaver_server_core::RssRuleAction::Reject => Self::Reject,
            weaver_server_core::RssRuleAction::Match => Self::Match,
        }
    }
}

impl From<RssRuleActionGql> for weaver_server_core::RssRuleAction {
    fn from(value: RssRuleActionGql) -> Self {
        match value {
            RssRuleActionGql::Accept => Self::Accept,
            RssRuleActionGql::Reject => Self::Reject,
            RssRuleActionGql::Match => Self::Match,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct RssRule {
    pub id: u32,
    pub feed_id: u32,
    pub sort_order: i32,
    pub enabled: bool,
    pub action: RssRuleActionGql,
    pub title_regex: Option<String>,
    pub item_categories: Vec<String>,
    pub min_size_bytes: Option<u64>,
    pub max_size_bytes: Option<u64>,
    pub category_override: Option<String>,
    pub metadata: Vec<MetadataEntry>,
}

impl RssRule {
    pub fn from_row(rule: &weaver_server_core::RssRuleRow) -> Self {
        Self {
            id: rule.id,
            feed_id: rule.feed_id,
            sort_order: rule.sort_order,
            enabled: rule.enabled,
            action: rule.action.into(),
            title_regex: rule.title_regex.clone(),
            item_categories: rule.item_categories.clone(),
            min_size_bytes: rule.min_size_bytes,
            max_size_bytes: rule.max_size_bytes,
            category_override: rule.category_override.clone(),
            metadata: rule
                .metadata
                .iter()
                .map(|(key, value)| MetadataEntry {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
        }
    }
}

#[derive(Debug, InputObject)]
pub struct RssRuleInput {
    #[graphql(default = true)]
    pub enabled: bool,
    pub sort_order: i32,
    pub action: RssRuleActionGql,
    pub title_regex: Option<String>,
    pub item_categories: Option<Vec<String>>,
    pub min_size_bytes: Option<u64>,
    pub max_size_bytes: Option<u64>,
    pub category_override: Option<String>,
    pub metadata: Option<Vec<MetadataInput>>,
}

/// Why no answer came to a feed's poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "RssFeedFault")]
pub enum RssFeedFaultGql {
    /// The feed's route is closed or down.
    NoRoute,
    /// The routes were being changed.
    RoutesChanging,
    /// Its name does not resolve.
    NameUnresolved,
    /// Its address is not one Weaver may ask.
    AddressRefused,
    TlsFailed,
    TimedOut,
    ConnectionFailed,
    /// Its URL, or one it redirects to, cannot be asked.
    BadUrl,
    /// It, or an address it redirects to, is an I2P host, and the route does not
    /// end at an I2P proxy.
    #[graphql(name = "I2P_HOST_OFF_I2P")]
    I2pHostOffI2p,
    /// The route ends at an I2P proxy, and it, or an address it redirects to, is
    /// no I2P host.
    #[graphql(name = "OTHER_HOST_ON_I2P")]
    OtherHostOnI2p,
    /// It, or an address it redirects to, is an I2P host asked over https.
    #[graphql(name = "HTTPS_ON_I2P")]
    HttpsOnI2p,
    /// What it answered is no feed.
    NotAFeed,
    /// It answered with a status that is no success.
    HttpStatus,
    /// Its answer was not read to its end, or is too large.
    Unread,
    /// A secret its URL or password names cannot be used.
    SecretUnavailable,
    /// One of its feed scripts failed.
    ScriptFailed,
    /// Weaver's own store did not answer.
    StorageFailed,
    /// A cause with no code of its own, or one this build does not know.
    Unknown,
}

impl From<FeedFetchFault> for RssFeedFaultGql {
    fn from(fault: FeedFetchFault) -> Self {
        match fault {
            FeedFetchFault::NoRoute => Self::NoRoute,
            FeedFetchFault::RoutesChanging => Self::RoutesChanging,
            FeedFetchFault::Resolve => Self::NameUnresolved,
            FeedFetchFault::AddressRefused => Self::AddressRefused,
            FeedFetchFault::Tls => Self::TlsFailed,
            FeedFetchFault::TimedOut => Self::TimedOut,
            FeedFetchFault::Connection => Self::ConnectionFailed,
            FeedFetchFault::Url => Self::BadUrl,
            FeedFetchFault::I2pHostOffI2p => Self::I2pHostOffI2p,
            FeedFetchFault::OtherHostOnI2p => Self::OtherHostOnI2p,
            FeedFetchFault::HttpsOnI2p => Self::HttpsOnI2p,
            FeedFetchFault::NotAFeed => Self::NotAFeed,
            FeedFetchFault::HttpStatus => Self::HttpStatus,
            FeedFetchFault::Unread => Self::Unread,
            FeedFetchFault::Secret => Self::SecretUnavailable,
            FeedFetchFault::Script => Self::ScriptFailed,
            FeedFetchFault::Storage => Self::StorageFailed,
            FeedFetchFault::Unknown => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct RssFeedSyncResult {
    pub feed_id: u32,
    pub feed_name: String,
    pub items_fetched: u32,
    pub items_new: u32,
    pub items_accepted: u32,
    pub items_submitted: u32,
    pub items_ignored: u32,
    pub errors: Vec<String>,
    /// Why the feed was not read; null when it was.
    pub fault: Option<RssFeedFaultGql>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct RssSyncReport {
    pub feeds_polled: u32,
    pub items_fetched: u32,
    pub items_new: u32,
    pub items_accepted: u32,
    pub items_submitted: u32,
    pub items_ignored: u32,
    pub errors: Vec<String>,
    pub feed_results: Vec<RssFeedSyncResult>,
}

impl RssSyncReport {
    pub fn from_domain(report: &weaver_server_core::rss::RssSyncReport) -> Self {
        Self {
            feeds_polled: report.feeds_polled,
            items_fetched: report.items_fetched,
            items_new: report.items_new,
            items_accepted: report.items_accepted,
            items_submitted: report.items_submitted,
            items_ignored: report.items_ignored,
            errors: report.errors.iter().map(ToString::to_string).collect(),
            feed_results: report
                .feed_results
                .iter()
                .map(|feed| RssFeedSyncResult {
                    feed_id: feed.feed_id,
                    feed_name: feed.feed_name.clone(),
                    items_fetched: feed.items_fetched,
                    items_new: feed.items_new,
                    items_accepted: feed.items_accepted,
                    items_submitted: feed.items_submitted,
                    items_ignored: feed.items_ignored,
                    errors: feed.errors.iter().map(ToString::to_string).collect(),
                    fault: feed.fault().map(RssFeedFaultGql::from),
                })
                .collect(),
        }
    }
}

/// What a feed's item came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "RssSeenDecision")]
pub enum RssSeenDecisionGql {
    Accepted,
    Rejected,
    Ignored,
    Submitted,
    Error,
    Waiting,
    /// A decision this version does not know.
    Unknown,
}

impl From<&RssSeenDecision> for RssSeenDecisionGql {
    fn from(decision: &RssSeenDecision) -> Self {
        match decision {
            RssSeenDecision::Accepted => Self::Accepted,
            RssSeenDecision::Rejected => Self::Rejected,
            RssSeenDecision::Ignored => Self::Ignored,
            RssSeenDecision::Submitted => Self::Submitted,
            RssSeenDecision::Error => Self::Error,
            RssSeenDecision::Waiting => Self::Waiting,
            RssSeenDecision::Other(_) => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct RssSeenItem {
    pub feed_id: u32,
    pub item_id: String,
    pub item_title: String,
    pub published_at: Option<f64>,
    pub size_bytes: Option<u64>,
    /// What the item came to.
    pub decision: RssSeenDecisionGql,
    pub seen_at: f64,
    pub job_id: Option<u64>,
    pub item_url: Option<String>,
    pub error: Option<String>,
}

impl RssSeenItem {
    pub fn from_row(item: &weaver_server_core::RssSeenItemRow) -> Self {
        Self {
            feed_id: item.feed_id,
            item_id: item.item_id.clone(),
            item_title: item.item_title.clone(),
            published_at: item.published_at.map(|value| value as f64 * 1000.0),
            size_bytes: item.size_bytes,
            decision: (&item.decision).into(),
            seen_at: item.seen_at as f64 * 1000.0,
            job_id: item.job_id,
            item_url: item.item_url.clone(),
            error: item.error.clone(),
        }
    }
}

#[ComplexObject]
impl crate::rss::types::RssFeed {
    async fn route(&self, ctx: &Context<'_>) -> Result<crate::networking::RouteGql> {
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        Ok(spawn_blocking_db("network.consumer_route", move || {
            db.proxy_routing_policy(Consumer::Rss(id))
        })
        .await?
        .into())
    }
    #[graphql(deprecation = "Use route for the full route; routing is the first-leg projection.")]
    async fn routing(&self, ctx: &Context<'_>) -> Result<RoutingPolicyGql> {
        policy_for(ctx, Consumer::Rss(self.id)).await
    }
    async fn routing_status(&self, ctx: &Context<'_>) -> Result<RoutingStatus> {
        status_for(ctx, Consumer::Rss(self.id))
    }
}

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct RssFeed {
    /// The feed script jobs that rewrite this feed, in the order they run.
    #[graphql(name = "scriptInstanceIds")]
    pub scripts: Vec<String>,
    pub id: u32,
    pub name: String,
    /// `{secret:NAME}` stands for a named secret, by the name it has now.
    pub url: String,
    pub enabled: bool,
    pub poll_interval_secs: u32,
    pub username: Option<String>,
    /// Whether it has a password, typed or a named secret.
    pub has_password: bool,
    /// The named secret that is its password. Null when it has none, or one
    /// that was typed.
    pub password_secret: Option<SecretRefGql>,
    pub default_category: Option<String>,
    pub default_metadata: Vec<MetadataEntry>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub last_polled_at: Option<f64>,
    pub last_success_at: Option<f64>,
    pub last_error: Option<String>,
    /// Why the last poll failed, by its cause; null when it did not.
    pub last_fault: Option<RssFeedFaultGql>,
    pub consecutive_failures: u32,
    pub rules: Vec<RssRule>,
}

impl RssFeed {
    pub fn from_row(
        feed: &weaver_server_core::RssFeedRow,
        links: &FeedLinks,
        rules: Vec<RssRule>,
    ) -> Self {
        let password_secret = links.password().cloned().map(SecretRefGql::from);
        Self {
            id: feed.id,
            scripts: feed.scripts.clone(),
            name: feed.name.clone(),
            url: links.shown_url(&feed.url),
            enabled: feed.enabled,
            poll_interval_secs: feed.poll_interval_secs,
            username: feed.username.clone(),
            has_password: feed.password.is_some() || password_secret.is_some(),
            password_secret,
            default_category: feed.default_category.clone(),
            default_metadata: feed
                .default_metadata
                .iter()
                .map(|(key, value)| MetadataEntry {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
            etag: feed.etag.clone(),
            last_modified: feed.last_modified.clone(),
            last_polled_at: feed.last_polled_at.map(|value| value as f64 * 1000.0),
            last_success_at: feed.last_success_at.map(|value| value as f64 * 1000.0),
            last_error: feed.last_error.clone(),
            last_fault: feed.last_fault.map(RssFeedFaultGql::from),
            consecutive_failures: feed.consecutive_failures,
            rules,
        }
    }
}
