// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::resolver_utils::enum_value;
use graphql_turbo::{Context, ErrorExtensions, Object, Result};
use regex::Regex;
use weaver_server_core::proxies::{Consumer, RoutingPolicy, i2p_address_fault};
use weaver_server_core::rss::RssPersistenceQueries;
use weaver_server_core::rss::RssQueries;
use weaver_server_core::rss::feed_secrets::{
    FeedLinkIds, FeedLinks, FeedSecretSlot, RssFeedSecretsQueries,
};
use weaver_server_core::rss::persistence::SavedFeed;
use weaver_server_core::secrets::address::{AddressFault, LinkedAddress, Parts, check_placement};
use weaver_server_core::secrets::{
    LinkFault, PostProcessingSecretsQueries, SecretEdit, SecretId, directs_secret, linked_value,
    moved,
};

use crate::rss::types::RssFeedInput;
use crate::torrents::cross_seed_controls::require_cross_seeding;
use weaver_server_api_core::auth::{
    AdminGuard, graphql_error, invalid_input, not_found, require_fresh_admin,
};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_core::secret_text::{SecretTextReason, address_refusal};
use weaver_server_api_shared::routes::{draft_route, refresh, runtime, selected_policy};
use weaver_server_api_shared::rss::require_rss_feeds;
use weaver_server_api_shared::scripts::require_scripts_offered;
use weaver_server_api_shared::torrents::left_out;
use weaver_server_api_types::jobs::types::MetadataInput;
use weaver_server_api_types::rss::types::{
    RssFeed, RssFeedFaultGql, RssRule, RssRuleActionGql, RssRuleInput, RssSyncReport,
};
use weaver_server_core::rss::RssService;
use weaver_server_core::{Database, RssFeedRow, RssRuleRow};

#[derive(Default)]
pub struct RssMutation;

#[Object]
impl RssMutation {
    #[graphql(guard = "AdminGuard")]
    async fn preview_rss_feed(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<Vec<weaver_server_api_types::rss::types::RssSeenItem>> {
        require_rss_feeds(ctx)?;
        let rows = ctx
            .data::<RssService>()?
            .preview_feed(id)
            .await
            .map_err(rss_service_error)?;
        Ok(rows
            .iter()
            .map(weaver_server_api_types::rss::types::RssSeenItem::from_row)
            .collect())
    }
    /// Add a new RSS feed. A build without RSS feeds refuses this and every
    /// other change to a feed, its rules or its seen items, a preview and a
    /// sync (`NOT_IN_BUILD`).
    #[graphql(guard = "AdminGuard")]
    async fn add_rss_feed(&self, ctx: &Context<'_>, input: RssFeedInput) -> Result<RssFeed> {
        require_rss_feeds(ctx)?;
        let feed_url = validate_feed_input(&input)?;
        check_feed_name(&input.name, None)?;
        check_template_input(&[], input.default_metadata.as_deref())?;
        if input
            .scripts
            .as_deref()
            .is_some_and(|scripts| !scripts.is_empty())
        {
            require_scripts_offered(ctx.data::<Database>()?)?;
        }
        let proxy_runtime = ctx
            .data::<weaver_server_core::SchedulerHandle>()?
            .proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let routing: Option<weaver_server_core::proxies::RoutingPolicy> =
            selected_policy(input.routing.clone(), input.route.clone())?;
        let _route = draft_route(
            ctx,
            weaver_server_core::proxies::Consumer::Rss(0),
            selected_policy(input.routing.clone(), input.route.clone())?,
        )?;
        check_feed_host(ctx, Consumer::Rss(0), routing.as_ref(), &feed_url)?;

        let db = ctx.data::<Database>()?.clone();
        let (row, links) = {
            let db = db.clone();
            spawn_blocking_with(
                move || {
                    weaver_server_core::post_processing::feed::validate_feed_script_selection(
                        &db,
                        input.scripts.as_deref().unwrap_or_default(),
                    )
                    .map_err(state_error)?;
                    let links = linking(&db, None, &input)?;
                    let id = db.next_rss_feed_id().map_err(state_error)?;
                    Ok((rss_feed_row_from_create(id, input, &links), links))
                },
                |error| error,
            )
            .await?
        };
        if links.directs_secret {
            require_fresh_admin(ctx).await?;
        }
        let feed = spawn_blocking_with(
            move || {
                let saved = db.insert_linked_rss_feed(&row, links.ids, routing.as_ref());
                saved_feed(&db, &row, saved.map_err(state_error)?)
            },
            |error| error,
        )
        .await?;

        refresh(ctx).await?;
        Ok(feed)
    }
    /// Update an RSS feed.
    #[graphql(guard = "AdminGuard")]
    async fn update_rss_feed(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: RssFeedInput,
    ) -> Result<RssFeed> {
        require_rss_feeds(ctx)?;
        let feed_url = validate_feed_input(&input)?;
        let proxy_runtime = ctx
            .data::<weaver_server_core::SchedulerHandle>()?
            .proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let routing: Option<weaver_server_core::proxies::RoutingPolicy> =
            selected_policy(input.routing.clone(), input.route.clone())?;
        let _route = draft_route(
            ctx,
            weaver_server_core::proxies::Consumer::Rss(id),
            selected_policy(input.routing.clone(), input.route.clone())?,
        )?;
        check_feed_host(ctx, Consumer::Rss(id), routing.as_ref(), &feed_url)?;

        let db = ctx.data::<Database>()?.clone();
        let prepare = {
            let db = db.clone();
            move || {
                let Some(existing) = db.get_rss_feed(id).map_err(state_error)? else {
                    return Err(not_found(format!(
                        "database error: RSS feed {id} not found"
                    )));
                };
                check_feed_name(&input.name, Some(&existing.name))?;
                check_template_input(
                    &existing.default_metadata,
                    input.default_metadata.as_deref(),
                )?;
                if input
                    .scripts
                    .as_ref()
                    .is_some_and(|scripts| *scripts != existing.scripts)
                {
                    require_scripts_offered(&db)?;
                }
                let links = linking(&db, Some(&existing), &input)?;
                let row = rss_feed_row_from_update(existing, input, &links);
                weaver_server_core::post_processing::feed::validate_feed_script_selection(
                    &db,
                    &row.scripts,
                )
                .map_err(state_error)?;
                Ok((row, links))
            }
        };
        let (row, links) = spawn_blocking_with(prepare, |error| error).await?;
        if links.directs_secret {
            require_fresh_admin(ctx).await?;
        }
        let feed = spawn_blocking_with(
            move || {
                let saved = db.update_linked_rss_feed(&row, links.ids, routing.as_ref());
                saved_feed(&db, &row, saved.map_err(state_error)?)
            },
            |error| error,
        )
        .await?;

        refresh(ctx).await?;
        Ok(feed)
    }
    /// Delete an RSS feed.
    #[graphql(guard = "AdminGuard")]
    async fn delete_rss_feed(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        require_rss_feeds(ctx)?;
        let proxy_runtime = ctx
            .data::<weaver_server_core::SchedulerHandle>()?
            .proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let db = ctx.data::<Database>()?.clone();
        let deleted = spawn_blocking_with(move || db.delete_rss_feed(id), state_error).await?;
        refresh(ctx).await?;
        Ok(deleted)
    }
    /// Add a new RSS rule. One that is enabled with the `MATCH` action is
    /// refused while cross-seeding is off (`CROSS_SEEDING_OFF`), and in a build
    /// without it (`NOT_IN_BUILD`).
    #[graphql(guard = "AdminGuard")]
    async fn add_rss_rule(
        &self,
        ctx: &Context<'_>,
        feed_id: u32,
        input: RssRuleInput,
    ) -> Result<RssRule> {
        require_rss_feeds(ctx)?;
        validate_rule_input(&input)?;
        check_match_rule(ctx, &input).await?;
        check_template_input(&[], input.metadata.as_deref())?;

        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || {
                if db.get_rss_feed(feed_id).map_err(state_error)?.is_none() {
                    return Err(not_found(format!(
                        "database error: RSS feed {feed_id} not found"
                    )));
                }
                let id = db.next_rss_rule_id().map_err(state_error)?;
                let row = rss_rule_row_from_input(id, feed_id, input);
                db.insert_rss_rule(&row).map_err(state_error)?;
                Ok(RssRule::from_row(&row))
            },
            |error| error,
        )
        .await
    }
    /// Update an RSS rule. Refused as `addRssRule` refuses one.
    #[graphql(guard = "AdminGuard")]
    async fn update_rss_rule(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: RssRuleInput,
    ) -> Result<RssRule> {
        require_rss_feeds(ctx)?;
        validate_rule_input(&input)?;
        check_match_rule(ctx, &input).await?;

        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || {
                let Some(existing) = db.get_rss_rule(id).map_err(state_error)? else {
                    return Err(not_found(format!(
                        "database error: RSS rule {id} not found"
                    )));
                };
                check_template_input(&existing.metadata, input.metadata.as_deref())?;
                let row = rss_rule_row_from_input(id, existing.feed_id, input);
                db.update_rss_rule(&row).map_err(state_error)?;
                Ok(RssRule::from_row(&row))
            },
            |error| error,
        )
        .await
    }
    /// Delete an RSS rule.
    #[graphql(guard = "AdminGuard")]
    async fn delete_rss_rule(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        require_rss_feeds(ctx)?;
        let db = ctx.data::<Database>()?.clone();
        let deleted = spawn_blocking_with(move || db.delete_rss_rule(id), state_error).await?;
        Ok(deleted)
    }
    /// Run RSS sync immediately for all enabled feeds or one specific feed.
    #[graphql(guard = "AdminGuard")]
    async fn run_rss_sync(&self, ctx: &Context<'_>, feed_id: Option<u32>) -> Result<RssSyncReport> {
        require_rss_feeds(ctx)?;
        let rss = ctx.data::<RssService>()?;
        let report = match feed_id {
            Some(feed_id) => rss.run_feed_sync(feed_id).await,
            None => rss.run_all_sync().await,
        }
        .map_err(rss_service_error)?;
        Ok(RssSyncReport::from_domain(&report))
    }
    /// Forget one seen RSS item so it can be reconsidered on a future sync.
    #[graphql(guard = "AdminGuard")]
    async fn delete_rss_seen_item(
        &self,
        ctx: &Context<'_>,
        feed_id: u32,
        item_id: String,
    ) -> Result<bool> {
        require_rss_feeds(ctx)?;
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || db.delete_rss_seen_item(feed_id, &item_id),
            state_error,
        )
        .await
    }
    /// Clear seen RSS items, either globally or for one feed.
    #[graphql(guard = "AdminGuard")]
    async fn clear_rss_seen_items(&self, ctx: &Context<'_>, feed_id: Option<u32>) -> Result<u32> {
        require_rss_feeds(ctx)?;
        let db = ctx.data::<Database>()?.clone();
        let cleared =
            spawn_blocking_with(move || db.clear_rss_seen_items(feed_id), state_error).await?;
        Ok(cleared as u32)
    }

    // ── Schedules ───────────────────────────────────────────────────────
}

// The longest feed name, in bytes. An item's job carries it as
// `rss.feed_name`.
const MAX_RSS_FEED_NAME_BYTES: usize = 256;

// A feed name being set or changed is at most `MAX_RSS_FEED_NAME_BYTES`. A
// feed keeping the name it has is not refused for it, so a feed saved with
// a longer name can still have its other fields edited.
fn check_feed_name(name: &str, existing: Option<&str>) -> Result<()> {
    if name.len() > MAX_RSS_FEED_NAME_BYTES && existing != Some(name) {
        return Err(invalid_input(format!(
            "an RSS feed name is at most {MAX_RSS_FEED_NAME_BYTES} bytes"
        )));
    }
    Ok(())
}

// The part of a feed a refusal for a linked secret, or for the URL's host, is
// about, given under `field`.
weaver_server_api_core::wire_word::wire_words! {
    RssFeedField {
        Url => "URL",
        Password => "PASSWORD",
    }
}

impl From<FeedSecretSlot> for RssFeedField {
    fn from(slot: FeedSecretSlot) -> Self {
        match slot {
            FeedSecretSlot::Url => Self::Url,
            FeedSecretSlot::Password => Self::Password,
        }
    }
}

// `refusal`, for what is given at `slot`.
fn refused_at(refusal: graphql_turbo::Error, slot: FeedSecretSlot) -> graphql_turbo::Error {
    refusal.extend_with(|_, extensions| extensions.set("field", RssFeedField::from(slot)))
}

// A feed's URL and password as they are stored, and what they link.
struct Linking {
    url: String,
    password: Option<String>,
    ids: FeedLinkIds,
    // Whether only who may change secrets may save it.
    directs_secret: bool,
}

fn password_edit(input: &RssFeedInput) -> SecretEdit {
    match (&input.password_secret_id, &input.password) {
        (Some(id), _) => SecretEdit::Link(SecretId::new(id)),
        (None, None) => SecretEdit::Keep,
        (None, Some(typed)) => match normalize_optional_string(Some(typed.clone())) {
            Some(typed) => SecretEdit::Set(typed),
            None => SecretEdit::Clear,
        },
    }
}

// What `input` makes of `existing`, or of a new feed. It is for who may change
// secrets when it links one that feed does not, or has one sent to another
// scheme, host or port than that feed is asked at.
fn linking(db: &Database, existing: Option<&RssFeedRow>, input: &RssFeedInput) -> Result<Linking> {
    let before = match existing {
        Some(feed) => db.rss_feed_links(feed.id).map_err(state_error)?,
        None => FeedLinks::default(),
    };
    let url = LinkedAddress::read(db, &input.url, Parts::PathAndQuery)
        .map_err(state_error)?
        .map_err(|fault| match fault {
            AddressFault::Unusable(_) => refused_at(
                SecretTextReason::SecretInvalid.refusal(),
                FeedSecretSlot::Url,
            ),
            AddressFault::Url | AddressFault::Misplaced | AddressFault::Unknown(_) => {
                address_refusal(fault)
            }
        })?;
    let (password, password_secret) = match password_edit(input) {
        SecretEdit::Keep => (
            existing.and_then(|feed| feed.password.clone()),
            before.password().map(|secret| SecretId::new(&secret.id)),
        ),
        SecretEdit::Clear => (None, None),
        SecretEdit::Set(typed) => (Some(typed), None),
        SecretEdit::Link(id) => (None, Some(id)),
    };
    if let Some(id) = &password_secret {
        let values = db
            .secret_values(std::slice::from_ref(id))
            .map_err(state_error)?;
        let reason = match linked_value(&values, id) {
            Ok(_) => None,
            Err(LinkFault::Sealed | LinkFault::Unusable) => Some(SecretTextReason::SecretInvalid),
            Err(LinkFault::Gone) => Some(SecretTextReason::SecretUnknown),
        };
        if let Some(reason) = reason {
            return Err(refused_at(reason.refusal(), FeedSecretSlot::Password));
        }
    }
    let in_url = url.secrets.into_iter().map(|id| (FeedSecretSlot::Url, id));
    let ids: FeedLinkIds = in_url
        .chain(password_secret.map(|id| (FeedSecretSlot::Password, id)))
        .collect();
    let url = url.stored;
    let elsewhere = existing.is_none_or(|feed| moved(&feed.url, &url));
    let directs_secret = directs_secret(&before.ids(), ids.iter().map(|(_, id)| id), elsewhere);
    Ok(Linking {
        url,
        password,
        ids,
        directs_secret,
    })
}

// `row` as it was saved, unless a secret it links went first.
fn saved_feed(db: &Database, row: &RssFeedRow, saved: SavedFeed) -> Result<RssFeed> {
    match saved {
        SavedFeed::Saved => {}
        SavedFeed::LinkedGone => return Err(SecretTextReason::SecretUnknown.refusal()),
    }
    let links = db.rss_feed_links(row.id).map_err(state_error)?;
    let rules = db.list_rss_rules(row.id).map_err(state_error)?;
    let rules = rules.iter().map(RssRule::from_row).collect();
    Ok(RssFeed::from_row(row, &links, rules))
}

// The URL a feed is given, whose host is as written: a secret is linked in
// its path and query alone.
fn validate_feed_input(input: &RssFeedInput) -> Result<reqwest::Url> {
    check_placement(&input.url, Parts::PathAndQuery).map_err(address_refusal)?;
    let url = reqwest::Url::parse(&input.url)
        .map_err(|e| invalid_input(format!("invalid RSS feed URL: {e}")))?;
    match url.scheme() {
        "http" | "https" => {}
        other => {
            return Err(invalid_input(format!(
                "unsupported RSS feed URL scheme: {other}"
            )));
        }
    }
    if let Some(interval) = input.poll_interval_secs
        && interval == 0
    {
        return Err(invalid_input("poll_interval_secs must be greater than 0"));
    }
    Ok(url)
}

// A feed's URL is one its route can ask: the one it is `given`, or the one
// `consumer` has.
fn check_feed_host(
    ctx: &Context<'_>,
    consumer: Consumer,
    given: Option<&RoutingPolicy>,
    url: &reqwest::Url,
) -> Result<()> {
    let runtime = runtime(ctx)?;
    let on_i2p = match given {
        Some(policy) => runtime.network.policy_ends_in_i2p(policy),
        None => runtime
            .network
            .policy_ends_in_i2p(&runtime.policy(consumer)),
    };
    match i2p_address_fault(url, on_i2p) {
        Some(fault) => Err(refused_at(
            SecretTextReason::from(fault).refusal(),
            FeedSecretSlot::Url,
        )),
        None => Ok(()),
    }
}

fn validate_rule_input(input: &RssRuleInput) -> Result<()> {
    if let Some(pattern) = &input.title_regex {
        Regex::new(pattern).map_err(|e| invalid_input(format!("invalid title_regex: {e}")))?;
    }
    if let (Some(min), Some(max)) = (input.min_size_bytes, input.max_size_bytes)
        && min > max
    {
        return Err(invalid_input(
            "min_size_bytes cannot be greater than max_size_bytes",
        ));
    }
    Ok(())
}

// One stored while cross-seeding was on, or by a build with it, can be turned
// off, edited while off or deleted.
async fn check_match_rule(ctx: &Context<'_>, input: &RssRuleInput) -> Result<()> {
    match input.action {
        RssRuleActionGql::Match if input.enabled => require_cross_seeding(ctx).await,
        RssRuleActionGql::Match | RssRuleActionGql::Accept | RssRuleActionGql::Reject => Ok(()),
    }
}

fn rss_feed_row_from_create(id: u32, input: RssFeedInput, links: &Linking) -> RssFeedRow {
    RssFeedRow {
        scripts: input.scripts.unwrap_or_default(),
        id,
        name: input.name,
        url: links.url.clone(),
        enabled: input.enabled,
        poll_interval_secs: input.poll_interval_secs.unwrap_or(900),
        username: normalize_optional_string(input.username),
        password: links.password.clone(),
        default_category: normalize_optional_string(input.default_category),
        default_metadata: metadata_input_to_pairs(input.default_metadata),
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    }
}

fn rss_feed_row_from_update(
    existing: RssFeedRow,
    input: RssFeedInput,
    links: &Linking,
) -> RssFeedRow {
    RssFeedRow {
        scripts: input.scripts.unwrap_or(existing.scripts),
        id: existing.id,
        name: input.name,
        url: links.url.clone(),
        enabled: input.enabled,
        poll_interval_secs: input
            .poll_interval_secs
            .unwrap_or(existing.poll_interval_secs.max(1)),
        username: merge_optional_string(existing.username, input.username),
        password: links.password.clone(),
        default_category: merge_optional_string(existing.default_category, input.default_category),
        default_metadata: input
            .default_metadata
            .map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| (entry.key, entry.value))
                    .collect()
            })
            .unwrap_or(existing.default_metadata),
        etag: existing.etag,
        last_modified: existing.last_modified,
        last_polled_at: existing.last_polled_at,
        last_success_at: existing.last_success_at,
        last_error: existing.last_error,
        last_fault: existing.last_fault,
        consecutive_failures: existing.consecutive_failures,
    }
}

fn rss_rule_row_from_input(id: u32, feed_id: u32, input: RssRuleInput) -> RssRuleRow {
    RssRuleRow {
        id,
        feed_id,
        sort_order: input.sort_order,
        enabled: input.enabled,
        action: match input.action {
            RssRuleActionGql::Accept => weaver_server_core::RssRuleAction::Accept,
            RssRuleActionGql::Reject => weaver_server_core::RssRuleAction::Reject,
            RssRuleActionGql::Match => weaver_server_core::RssRuleAction::Match,
        },
        title_regex: normalize_optional_string(input.title_regex),
        item_categories: input.item_categories.unwrap_or_default(),
        min_size_bytes: input.min_size_bytes,
        max_size_bytes: input.max_size_bytes,
        category_override: normalize_optional_string(input.category_override),
        metadata: metadata_input_to_pairs(input.metadata),
    }
}

// A template an add or update sends, held to the attribute bounds as an edit
// of the one it replaces: refused only when it grows past a bound.
fn check_template_input(
    existing: &[(String, String)],
    input: Option<&[MetadataInput]>,
) -> Result<()> {
    let Some(input) = input else {
        return Ok(());
    };
    let template = input
        .iter()
        .map(|entry| (entry.key.clone(), entry.value.clone()))
        .collect::<Vec<_>>();
    weaver_server_core::history::attributes::check_attribute_edit(existing, &template)
        .map_err(weaver_server_api_types::jobs::types::attribute_limit_error)
}

fn metadata_input_to_pairs(entries: Option<Vec<MetadataInput>>) -> Vec<(String, String)> {
    entries
        .unwrap_or_default()
        .into_iter()
        .map(|entry| (entry.key, entry.value))
        .collect()
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn merge_optional_string(existing: Option<String>, incoming: Option<String>) -> Option<String> {
    match incoming {
        Some(value) => normalize_optional_string(Some(value)),
        None => existing,
    }
}

// A feed preview or sync that failed, worded as it stands: a feed that is
// not there, one that could not be fetched or read, or routes mid-reload. One
// not fetched or not read gives its cause under `reason`, as
// `RssFeed.lastFault` does.
fn rss_service_error(error: weaver_server_core::rss::RssServiceError) -> graphql_turbo::Error {
    use weaver_server_core::rss::RssServiceError;
    match error {
        RssServiceError::FeedNotFound(_) => not_found(error.to_string()),
        RssServiceError::Parse(_) | RssServiceError::Http(_) => {
            let refused = graphql_error(RefusalCode::FeedUnreadable, error.to_string());
            let fault = error.fetch_fault();
            refused.extend_with(|_, extensions| {
                extensions.set("reason", enum_value(RssFeedFaultGql::from(fault)));
            })
        }
        RssServiceError::RoutesChanging => graphql_error(RefusalCode::Conflict, error.to_string()),
        RssServiceError::NotInBuild(refused) => left_out(refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::rss::RssServiceError;

    // A feed that could not be fetched or read is unreadable, a reload of the
    // routes is a conflict, and a missing feed is not found. Each keeps its
    // sentence.
    #[test]
    fn each_feed_failure_carries_the_code_of_its_kind() {
        let cases = [
            (RssServiceError::FeedNotFound(4), "NOT_FOUND"),
            (
                RssServiceError::Parse(weaver_server_core::rss::FeedUnread::Script(Box::new(
                    weaver_server_core::post_processing::feed::FeedScriptFault::RewrittenTooLarge,
                ))),
                "FEED_UNREADABLE",
            ),
            (
                RssServiceError::Http(weaver_server_core::rss::FeedUnfetched::NoRoute),
                "FEED_UNREADABLE",
            ),
            (RssServiceError::RoutesChanging, "CONFLICT"),
            (
                RssServiceError::NotInBuild(weaver_server_core::settings::model::RssFeedsLeftOut),
                "NOT_IN_BUILD",
            ),
        ];
        for (error, code) in cases {
            // A feed not fetched or not read gives its cause.
            let reason = match &error {
                RssServiceError::Http(_) => Some(RssFeedFaultGql::NoRoute),
                RssServiceError::Parse(_) => Some(RssFeedFaultGql::ScriptFailed),
                RssServiceError::FeedNotFound(_)
                | RssServiceError::RoutesChanging
                | RssServiceError::NotInBuild(_) => None,
            }
            .map(enum_value);
            let message = error.to_string();
            let refused = rss_service_error(error);
            assert_eq!(refused.message, message);
            assert_eq!(
                refused.extensions().get("code"),
                Some(&graphql_turbo::Value::from(code))
            );
            assert_eq!(refused.extensions().get("reason"), reason.as_ref());
        }
    }

    // A template past a bound is refused whole on add; one already stored
    // past it may be sent back as it is, or smaller, but not grown.
    #[test]
    fn rss_templates_are_held_to_the_attribute_bounds() {
        use weaver_server_core::history::attributes::MAX_ATTRIBUTES;
        let inputs = |count: usize| {
            (0..count)
                .map(|at| MetadataInput {
                    key: format!("key{at}"),
                    value: "v".into(),
                })
                .collect::<Vec<_>>()
        };
        let pairs = |count: usize| {
            (0..count)
                .map(|at| (format!("key{at}"), "v".to_string()))
                .collect::<Vec<_>>()
        };
        let reason = |error: graphql_turbo::Error| {
            let extensions = error.extensions();
            (
                extensions.get("code").cloned(),
                extensions.get("reason").cloned(),
            )
        };
        assert!(check_template_input(&[], None).is_ok());
        assert!(check_template_input(&[], Some(&inputs(MAX_ATTRIBUTES))).is_ok());
        assert_eq!(
            reason(check_template_input(&[], Some(&inputs(MAX_ATTRIBUTES + 1))).unwrap_err()),
            (
                Some(graphql_turbo::Value::from("INVALID_INPUT")),
                Some(graphql_turbo::Value::from("ATTRIBUTE_COUNT"))
            )
        );
        let stored = pairs(MAX_ATTRIBUTES + 2);
        assert!(check_template_input(&stored, Some(&inputs(MAX_ATTRIBUTES + 2))).is_ok());
        assert!(check_template_input(&stored, Some(&inputs(MAX_ATTRIBUTES + 1))).is_ok());
        assert!(check_template_input(&stored, Some(&inputs(MAX_ATTRIBUTES + 3))).is_err());
    }

    // A feed's name is bounded where it is set or changed, refused as
    // invalid input as the feed's other inputs are. A feed keeping a longer
    // name it already has is not refused for it.
    #[test]
    fn an_rss_feed_name_is_bounded() {
        let code = |error: graphql_turbo::Error| error.extensions().get("code").cloned();
        let fits = "n".repeat(MAX_RSS_FEED_NAME_BYTES);
        let long = "n".repeat(MAX_RSS_FEED_NAME_BYTES + 1);
        let longer = "m".repeat(MAX_RSS_FEED_NAME_BYTES + 1);

        // Create.
        assert!(check_feed_name(&fits, None).is_ok());
        assert_eq!(
            code(check_feed_name(&long, None).unwrap_err()),
            Some(graphql_turbo::Value::from("INVALID_INPUT"))
        );
        // Update: kept, changed to a long name, shortened.
        assert!(check_feed_name(&long, Some(&long)).is_ok());
        assert_eq!(
            code(check_feed_name(&longer, Some(&long)).unwrap_err()),
            Some(graphql_turbo::Value::from("INVALID_INPUT"))
        );
        assert_eq!(
            code(check_feed_name(&long, Some("Short")).unwrap_err()),
            Some(graphql_turbo::Value::from("INVALID_INPUT"))
        );
        assert!(check_feed_name(&fits, Some(&long)).is_ok());
    }
}
