// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;
use std::io::Cursor;

use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};
use regex::Regex;
use tracing::warn;

use weaver_server_base::date_text;
use weaver_server_ingest::ingest::classify::{Kind, classify};
use weaver_server_rss::rss::record::{RssFeedRow, RssRuleAction, RssRuleRow};
use weaver_server_settings::settings::model::CrossSeedingState;

use super::search_feed::{SaidHash, SearchItem};

pub(crate) use weaver_server_rss::rss::model::RssFeedSchedule;
pub const RSS_SYNC_TICK_SECS: u64 = 60;
pub const RSS_SEEN_RETENTION_SECS: i64 = 180 * 24 * 60 * 60;
/// How long a .torrent fetched to match a feed's item is kept. What came of
/// the item is kept as long as its seen row.
pub const MATCHED_METAINFO_RETENTION_SECS: i64 = 30 * 24 * 60 * 60;

#[derive(Debug, Clone)]
pub struct FeedItem {
    pub item_id: String,
    pub title: String,
    pub published_at: Option<i64>,
    pub size_bytes: Option<u64>,
    pub categories: Vec<String>,
    pub download_url: Option<String>,
    pub display_url: Option<String>,
    // The class of job the download link's declared type says it fetches,
    // read at parse time.
    pub declared: Option<weaver_server_jobs::jobs::model::Protocol>,
}

#[derive(Debug, Default)]
struct ParsedFeedEntry {
    id: String,
    title: Option<String>,
    published_at: Option<i64>,
    updated_at: Option<i64>,
    categories: Vec<String>,
    links: Vec<ParsedFeedLink>,
    enclosures: Vec<ParsedFeedLink>,
    // The size, magnet and hash attributes some feeds add.
    size: Option<u64>,
    magnet: Option<String>,
    infohash: Option<String>,
    // The size a feed states in an element of its own.
    stated_size: Option<u64>,
}

#[derive(Debug, Clone)]
struct ParsedFeedLink {
    href: String,
    length: Option<u64>,
    // The class of job its `type` attribute says it fetches.
    declared: Option<weaver_server_jobs::jobs::model::Protocol>,
}

#[derive(Debug, Clone)]
pub struct CompiledRule {
    pub row: RssRuleRow,
    pub(crate) title_regex: Option<Regex>,
}

pub fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub fn is_due(feed: &RssFeedRow, now: i64) -> bool {
    RssFeedSchedule {
        id: feed.id,
        enabled: feed.enabled,
        poll_interval_secs: feed.poll_interval_secs,
        last_polled_at: feed.last_polled_at,
    }
    .is_due(now)
}

pub fn apply_basic_auth(
    request: reqwest::RequestBuilder,
    feed: &RssFeedRow,
) -> reqwest::RequestBuilder {
    if let Some(username) = &feed.username {
        request.basic_auth(username, feed.password.clone())
    } else {
        request
    }
}

// The rules that decide a feed's items, in their order. One that is off is not
// among them, nor is one that makes cross-seeds unless cross-seeding is on.
pub fn compile_rules(
    rules: Vec<RssRuleRow>,
    cross_seeding: CrossSeedingState,
) -> Vec<CompiledRule> {
    rules
        .into_iter()
        .filter(|rule| rule.enabled && decides(rule.action, cross_seeding))
        .filter_map(|rule| {
            let title_regex = match &rule.title_regex {
                Some(pattern) => match Regex::new(pattern) {
                    Ok(regex) => Some(regex),
                    Err(error) => {
                        warn!(rule_id = rule.id, error = %error, "invalid RSS regex ignored");
                        return None;
                    }
                },
                None => None,
            };
            Some(CompiledRule {
                row: rule,
                title_regex,
            })
        })
        .collect()
}

fn decides(action: RssRuleAction, cross_seeding: CrossSeedingState) -> bool {
    match (action, cross_seeding) {
        (RssRuleAction::Match, CrossSeedingState::Off | CrossSeedingState::LeftOut) => false,
        (RssRuleAction::Match, CrossSeedingState::On)
        | (RssRuleAction::Accept | RssRuleAction::Reject, _) => true,
    }
}

pub fn evaluate_item<'a>(rules: &'a [CompiledRule], item: &FeedItem) -> Option<&'a CompiledRule> {
    rules.iter().find(|rule| rule_matches(rule, item))
}

pub(crate) fn rule_matches(rule: &CompiledRule, item: &FeedItem) -> bool {
    if let Some(regex) = &rule.title_regex
        && !regex.is_match(&item.title)
    {
        return false;
    }

    if !rule.row.item_categories.is_empty() {
        let wanted: Vec<String> = rule
            .row
            .item_categories
            .iter()
            .map(|value| value.to_ascii_lowercase())
            .collect();
        let item_categories: Vec<String> = item
            .categories
            .iter()
            .map(|value| value.to_ascii_lowercase())
            .collect();
        if !wanted
            .iter()
            .any(|wanted| item_categories.iter().any(|item| item == wanted))
        {
            return false;
        }
    }

    if let Some(min_size) = rule.row.min_size_bytes {
        let Some(size) = item.size_bytes else {
            return false;
        };
        if size < min_size {
            return false;
        }
    }

    if let Some(max_size) = rule.row.max_size_bytes {
        let Some(size) = item.size_bytes else {
            return false;
        };
        if size > max_size {
            return false;
        }
    }

    true
}

// The attributes an accepted item's job is added with: the feed's template,
// the rule's over it, then the item's own. The whole list is held to the
// attribute bounds, which count the templates as one client's attributes
// and hold the item's pairs to their own bound, so an item whose title, id
// or link carries them past it is refused, never cut short.
pub fn build_submission_metadata(
    feed: &RssFeedRow,
    rule: &RssRuleRow,
    item: &FeedItem,
) -> Result<Vec<(String, String)>, weaver_server_jobs::jobs::attributes::AttributeLimit> {
    use weaver_server_jobs::jobs::attributes::{RSS_ADDED_ATTRIBUTE_KEYS, check_attribute_bounds};
    let mut merged = BTreeMap::new();
    for (key, value) in &feed.default_metadata {
        merged.insert(key.clone(), value.clone());
    }
    for (key, value) in &rule.metadata {
        merged.insert(key.clone(), value.clone());
    }
    let [feed_id, feed_name, item_id, item_title, item_url] = RSS_ADDED_ATTRIBUTE_KEYS;
    let url = item.download_url.as_deref().or(item.display_url.as_deref());
    let feed_id_value = feed.id.to_string();
    let added = [
        Some((feed_id, feed_id_value.as_str())),
        Some((feed_name, feed.name.as_str())),
        Some((item_id, item.item_id.as_str())),
        Some((item_title, item.title.as_str())),
        url.map(|url| (item_url, url)),
    ];
    for (key, value) in added.into_iter().flatten() {
        merged.insert(key.to_string(), value.to_string());
    }
    check_attribute_bounds(
        merged
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )?;
    Ok(merged.into_iter().collect())
}

// Why a feed's XML did not read.
#[derive(Debug)]
pub enum FeedFault {
    Xml(quick_xml::Error),
    Attribute(quick_xml::events::attributes::AttrError),
}

impl std::fmt::Display for FeedFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Xml(error) => error.fmt(f),
            Self::Attribute(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for FeedFault {}

pub fn parse_feed_items(xml: &[u8]) -> Result<Vec<FeedItem>, FeedFault> {
    parse_entries(xml, feed_item_from_entry)
}

// The items of an answer to a search: as a feed's, with the size
// and the hash it states of each.
pub(super) fn parse_search_entries(xml: &[u8]) -> Result<Vec<SearchItem>, FeedFault> {
    parse_entries(xml, |entry| {
        let hash = entry.infohash.as_deref().and_then(SaidHash::read);
        let stated = entry.stated_size.or(entry.size).filter(|size| *size > 0);
        let mut item = feed_item_from_entry(entry);
        item.size_bytes = item.size_bytes.filter(|size| *size > 0).or(stated);
        SearchItem { item, hash }
    })
}

fn parse_entries<T>(xml: &[u8], made: impl Fn(ParsedFeedEntry) -> T) -> Result<Vec<T>, FeedFault> {
    let mut reader = Reader::from_reader(Cursor::new(xml));

    let mut buf = Vec::new();
    let mut text_buf = String::new();
    let mut current_entry: Option<ParsedFeedEntry> = None;
    let mut items = Vec::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Eof) => break,
            Ok(Event::Start(e)) => {
                let name = e.name();
                let raw = name.as_ref().to_ascii_lowercase();
                let local = local_name(name.as_ref()).to_ascii_lowercase();
                if local == "item" || local == "entry" {
                    current_entry = Some(ParsedFeedEntry::default());
                } else if let Some(entry) = current_entry.as_mut() {
                    apply_empty_feed_element(&reader, &e, &raw, &local, entry)?;
                }
                text_buf.clear();
            }
            Ok(Event::Empty(e)) => {
                let name = e.name();
                let raw = name.as_ref().to_ascii_lowercase();
                let local = local_name(name.as_ref()).to_ascii_lowercase();
                if let Some(entry) = current_entry.as_mut() {
                    apply_empty_feed_element(&reader, &e, &raw, &local, entry)?;
                }
                text_buf.clear();
            }
            // An element's text arrives in pieces, split at each reference.
            Ok(Event::Text(e)) => text_buf.push_str(&e.xml_content(XmlVersion::Implicit1_0)),
            Ok(Event::GeneralRef(e)) => match e.resolve_char_ref().map_err(FeedFault::Xml)? {
                Some(ch) => text_buf.push(ch),
                None => match quick_xml::escape::resolve_predefined_entity(&e) {
                    Some(text) => text_buf.push_str(text),
                    None => {
                        text_buf.push('&');
                        text_buf.push_str(&e);
                        text_buf.push(';');
                    }
                },
            },
            Ok(Event::End(e)) => {
                let name = e.name();
                let local = local_name(name.as_ref()).to_ascii_lowercase();
                if local == "item" || local == "entry" {
                    if let Some(entry) = current_entry.take() {
                        items.push(made(entry));
                    }
                } else if let Some(entry) = current_entry.as_mut() {
                    apply_text_feed_element(&local, text_buf.trim(), entry);
                }
                text_buf.clear();
            }
            Err(error) => return Err(FeedFault::Xml(error)),
            _ => {}
        }
        buf.clear();
    }

    Ok(items)
}

fn feed_item_from_entry(entry: ParsedFeedEntry) -> FeedItem {
    let title = entry
        .title
        .clone()
        .unwrap_or_else(|| "Untitled RSS Item".to_string());
    // The feed's own enclosure first, then a magnet, then a link that names
    // a download.
    let media_content = entry.enclosures.iter().find(|link| !link.href.is_empty());
    let magnet = || {
        entry.magnet.clone().or_else(|| {
            entry
                .links
                .iter()
                .map(|link| link.href.as_str())
                .chain(entry.infohash.as_deref())
                .find_map(|href| match classify(href.as_bytes()) {
                    Kind::Magnet(uri) => Some(uri),
                    _ => None,
                })
        })
    };
    let direct = || {
        entry
            .links
            .iter()
            .find(|link| looks_like_direct_download_url(&link.href))
    };
    let (download_url, declared) = match media_content {
        Some(link) => (Some(link.href.clone()), link.declared),
        None => match magnet() {
            Some(uri) => (Some(uri), None),
            None => direct().map_or((None, None), |link| {
                (Some(link.href.clone()), link.declared)
            }),
        },
    };
    let display_url = entry.links.first().map(|link| link.href.clone());
    let item_id = if !entry.id.is_empty() {
        entry.id
    } else if let Some(url) = download_url.clone().or_else(|| display_url.clone()) {
        url
    } else {
        // Neither: the item is named by its seen key, made from its title.
        super::persistence::seen_item_key(super::persistence::SeenId::Title(&title))
    };

    let size_bytes = media_content
        .and_then(|link| link.length)
        .or_else(|| {
            entry
                .links
                .iter()
                .find(|link| download_url.as_deref() == Some(link.href.as_str()))
                .and_then(|link| link.length)
        })
        .or(entry.size);

    FeedItem {
        item_id,
        title,
        published_at: entry.published_at.or(entry.updated_at),
        size_bytes,
        categories: entry.categories,
        download_url,
        display_url,
        declared,
    }
}

fn apply_empty_feed_element<R: std::io::BufRead>(
    reader: &Reader<R>,
    element: &BytesStart<'_>,
    raw_name: &str,
    local_name: &str,
    entry: &mut ParsedFeedEntry,
) -> Result<(), FeedFault> {
    match local_name {
        "link" => {
            if let Some(link) = feed_link_from_attrs(reader, element)? {
                let rel = attr_value_by_name(reader, element, "rel")?;
                if rel
                    .as_deref()
                    .is_some_and(|rel| rel.eq_ignore_ascii_case("enclosure"))
                {
                    entry.enclosures.push(link.clone());
                }
                entry.links.push(link);
            }
        }
        "enclosure" => {
            if let Some(link) = feed_link_from_attrs(reader, element)? {
                entry.enclosures.push(link);
            }
        }
        "content" if raw_name == "media:content" => {
            if let Some(link) = feed_link_from_attrs(reader, element)? {
                entry.enclosures.push(link);
            }
        }
        "category" => {
            if let Some(term) = attr_value_by_name(reader, element, "term")?
                && !term.is_empty()
            {
                entry.categories.push(term);
            }
        }
        "attr" => {
            let name = attr_value_by_name(reader, element, "name")?;
            let Some(value) =
                attr_value_by_name(reader, element, "value")?.filter(|value| !value.is_empty())
            else {
                return Ok(());
            };
            match name.map(|name| name.to_ascii_lowercase()).as_deref() {
                Some("size") => entry.size = value.parse().ok(),
                Some("magneturl") => entry.magnet = Some(value),
                Some("infohash") => entry.infohash = Some(value),
                Some("category") => entry.categories.push(value),
                _ => {}
            }
        }
        _ => {}
    }
    Ok(())
}

fn apply_text_feed_element(local_name: &str, text: &str, entry: &mut ParsedFeedEntry) {
    if text.is_empty() {
        return;
    }
    match local_name {
        "title" if entry.title.is_none() => entry.title = Some(text.to_string()),
        "id" | "guid" if entry.id.is_empty() => entry.id = text.to_string(),
        "link" => entry.links.push(ParsedFeedLink {
            href: text.to_string(),
            length: None,
            declared: None,
        }),
        "category" => entry.categories.push(text.to_string()),
        "pubdate" | "published" => entry.published_at = parse_feed_timestamp(text),
        "size" => entry.stated_size = text.parse().ok(),
        "updated" => entry.updated_at = parse_feed_timestamp(text),
        _ => {}
    }
}

fn feed_link_from_attrs<R: std::io::BufRead>(
    reader: &Reader<R>,
    element: &BytesStart<'_>,
) -> Result<Option<ParsedFeedLink>, FeedFault> {
    let href = match attr_value_by_name(reader, element, "href")? {
        Some(href) => Some(href),
        None => attr_value_by_name(reader, element, "url")?,
    };
    let Some(href) = href.filter(|href| !href.is_empty()) else {
        return Ok(None);
    };
    let length = match attr_value_by_name(reader, element, "length")? {
        Some(length) => Some(length),
        None => attr_value_by_name(reader, element, "filesize")?,
    }
    .and_then(|value| value.parse::<u64>().ok());
    let declared = attr_value_by_name(reader, element, "type")?
        .as_deref()
        .and_then(weaver_server_ingest::ingest::classify::declared_protocol);
    Ok(Some(ParsedFeedLink {
        href,
        length,
        declared,
    }))
}

fn attr_value_by_name<R: std::io::BufRead>(
    _reader: &Reader<R>,
    element: &BytesStart<'_>,
    wanted: &str,
) -> Result<Option<String>, FeedFault> {
    for attr in element.attributes() {
        let attr = attr.map_err(FeedFault::Attribute)?;
        if local_name(attr.key.as_ref()).eq_ignore_ascii_case(wanted) {
            let value = attr
                .normalized_value(XmlVersion::Implicit1_0)
                .map(std::borrow::Cow::into_owned)
                .unwrap_or_else(|_| attr.value.into_owned());
            return Ok(Some(value));
        }
    }
    Ok(None)
}

fn parse_feed_timestamp(value: &str) -> Option<i64> {
    date_text::parse_rfc3339(value)
        .or_else(|_| date_text::parse_rfc2822(value))
        .ok()
        .map(date_text::unix_seconds)
}

fn local_name(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

// A link to an NZB or a torrent file, by its path or its query's `t=get`.
pub(crate) fn looks_like_direct_download_url(url: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return false;
    };
    let path = parsed.path().to_ascii_lowercase();
    if path.ends_with(".nzb") || path.ends_with(".torrent") {
        return true;
    }
    parsed
        .query_pairs()
        .any(|(key, value)| key.eq_ignore_ascii_case("t") && value.eq_ignore_ascii_case("get"))
}
