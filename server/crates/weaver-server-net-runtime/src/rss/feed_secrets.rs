// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The named secrets an RSS feed links: any in its URL past the host, and one
// as its password. Its URL is stored with their ids and shown with their
// names; what they hold is put in only where the feed is asked. A filled feed
// holds secrets: it is not written to a log or stored, and no error here
// names any part of one.

use std::collections::{BTreeMap, BTreeSet};

use reqwest::Url;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::encryption::maybe_decrypt;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, max_rows_for_tx,
};
use weaver_server_db::persistence::store_fault::StoreFault;
use weaver_server_rss::rss::record::RssFeedRow;
use weaver_server_secrets::placeholder::{self, Piece, UnknownSecret};
use weaver_server_secrets::store::secrets_exist_tx;
use weaver_server_secrets::{
    BraceRule, NamedSecrets, SecretId, SecretRef, SecretValue, SecretValues,
};
use weaver_server_webhook_message::Escape;

use super::search_request::{LinkFault, linked_value};
use crate::database::NetDatabase;

// A brace of no placeholder is sent as it is.
const BRACES: BraceRule = BraceRule::Plain;

/// The part of a feed that links a named secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FeedSecretSlot {
    Url,
    Password,
}

impl FeedSecretSlot {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Url => "url",
            Self::Password => "password",
        }
    }

    pub fn from_persisted(word: &str) -> Option<Self> {
        match word {
            "url" => Some(Self::Url),
            "password" => Some(Self::Password),
            _ => None,
        }
    }

    fn of(word: String) -> Result<Self, StateError> {
        Self::from_persisted(&word)
            .ok_or_else(|| StateError::Database(StoreFault::UnknownRssSecretSlot(word)))
    }
}

/// Why a feed's URL cannot hold the placeholders it does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedUrlFault {
    /// It is no URL, whatever they stand for.
    Url,
    /// One is outside the path and the query.
    Misplaced,
    /// It links a secret by this name, which none has.
    Unknown(String),
}

/// The names of the secrets `url` links, as the operator wrote it.
pub fn secret_names(url: &str) -> Vec<&str> {
    placeholder::names(url, BRACES).collect()
}

/// `url`, as the operator wrote it and with each secret where one may be, as it
/// is stored: each by its id, `named` being the secrets of its names.
pub fn stored_url(
    url: &str,
    named: &NamedSecrets,
) -> Result<(String, Vec<SecretId>), FeedUrlFault> {
    placeholder::to_stored(url, BRACES, &|name| named.id(name))
        .map_err(|UnknownSecret { name, .. }| FeedUrlFault::Unknown(name))
}

/// Whether each secret `url` links is in its path or its query: whom a feed is
/// asked at is the same, whatever they hold.
pub fn check_placement(url: &str) -> Result<(), FeedUrlFault> {
    if secret_names(url).is_empty() {
        return Ok(());
    }
    let with = |value: &str| {
        let filled = placeholder::pieces(url, BRACES).map(|piece| match piece {
            Piece::Text(text) => text,
            Piece::Secret { .. } => value,
        });
        Url::parse(&filled.collect::<String>()).map_err(|_| FeedUrlFault::Url)
    };
    let (one, other) = (with("1")?, with("2")?);
    let fixed = |url: &Url| {
        let part = |part: Option<&str>| part.map(str::to_owned);
        (
            url.scheme().to_owned(),
            url.username().to_owned(),
            part(url.password()),
            part(url.host_str()),
            url.port(),
            part(url.fragment()),
        )
    };
    if fixed(&one) == fixed(&other) {
        Ok(())
    } else {
        Err(FeedUrlFault::Misplaced)
    }
}

/// What a feed is saved to link.
pub type FeedLinkIds = BTreeSet<(FeedSecretSlot, SecretId)>;

/// What a feed links, as it is shown.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FeedLinks(Vec<(FeedSecretSlot, SecretRef)>);

impl FeedLinks {
    /// Whether any part of the feed links `id`.
    pub fn holds(&self, id: &SecretId) -> bool {
        self.0.iter().any(|(_, secret)| secret.id == id.as_str())
    }

    /// The secret that is its password.
    pub fn password(&self) -> Option<&SecretRef> {
        self.0.iter().find_map(|(slot, secret)| match slot {
            FeedSecretSlot::Password => Some(secret),
            FeedSecretSlot::Url => None,
        })
    }

    /// `url`, as it is stored, as the operator edits it.
    pub fn shown_url(&self, url: &str) -> String {
        placeholder::to_shown(url, BRACES, &|id| {
            let mut secrets = self.0.iter().map(|(_, secret)| secret);
            let secret = secrets.find(|secret| secret.id == id.as_str());
            secret.map(|secret| secret.name.clone())
        })
    }
}

/// What a feed is asked with, as it is stored now: its URL and credentials,
/// and what the secrets they link hold.
pub struct FeedCredentials {
    url: String,
    username: Option<String>,
    password: Option<String>,
    password_secret: Option<SecretId>,
    values: SecretValues,
}

impl FeedCredentials {
    /// `feed` as it is asked for: with these, and every value in its place.
    pub fn fill(self, feed: RssFeedRow) -> Result<RssFeedRow, LinkFault> {
        let mut url = String::with_capacity(self.url.len());
        for piece in placeholder::pieces(&self.url, BRACES) {
            match piece {
                Piece::Text(text) => url.push_str(text),
                Piece::Secret { named, .. } => {
                    let value = linked_value(&self.values, &SecretId::new(named))?;
                    url.push_str(&Escape::Url.text(value));
                }
            }
        }
        let password = match &self.password_secret {
            Some(id) => Some(linked_value(&self.values, id)?.to_owned()),
            None => self.password,
        };
        Ok(RssFeedRow {
            url,
            username: self.username,
            password,
            ..feed
        })
    }
}

const LINKS_SQL: &str = "SELECT l.feed_id AS feed_id, l.slot AS slot, s.id AS id, s.name AS name \
      FROM rss_feed_secrets l JOIN secrets s ON s.id = l.secret_id";

// One row for each secret the feed links, and one for a feed that links none.
const CREDENTIALS_SQL: &str = "SELECT f.url AS url, f.username AS username, \
            f.password AS password, l.slot AS slot, l.secret_id AS secret_id, s.value AS value \
       FROM rss_feeds f \
       LEFT JOIN rss_feed_secrets l ON l.feed_id = f.id \
       LEFT JOIN secrets s ON s.id = l.secret_id \
      WHERE f.id = {}";

pub trait RssFeedSecretsQueries {
    /// What the feed `id` links.
    fn rss_feed_links(&self, id: u32) -> Result<FeedLinks, StateError>;
    /// What each feed that links any links, by its id.
    fn all_rss_feed_links(&self) -> Result<BTreeMap<u32, FeedLinks>, StateError>;
    /// What the feed `id` is asked with; None when there is no such feed.
    fn rss_feed_credentials(&self, id: u32) -> Result<Option<FeedCredentials>, StateError>;
}

impl<D: NetDatabase> RssFeedSecretsQueries for D {
    fn rss_feed_links(&self, id: u32) -> Result<FeedLinks, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!("{LINKS_SQL} WHERE l.feed_id = {{}} ORDER BY l.slot, s.id"),
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .iter()
            .map(link_of)
            .collect::<Result<_, _>>()
            .map(FeedLinks)
        })
    }

    fn all_rss_feed_links(&self) -> Result<BTreeMap<u32, FeedLinks>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut links = BTreeMap::<u32, FeedLinks>::new();
            for row in SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!("{LINKS_SQL} ORDER BY l.feed_id, l.slot, s.id"),
                &[],
            )
            .await?
            {
                let of = links.entry(row.i64("feed_id")? as u32).or_default();
                of.0.push(link_of(&row)?);
            }
            Ok(links)
        })
    }

    fn rss_feed_credentials(&self, id: u32) -> Result<Option<FeedCredentials>, StateError> {
        let datastore = self.borrow().datastore();
        let key = self.borrow().encryption_key().cloned();
        self.borrow().run_sql_blocking_read(async move {
            let key = key.as_ref();
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                CREDENTIALS_SQL,
                &[SqlArg::I64(i64::from(id))],
            )
            .await?;
            let Some(feed) = rows.first() else {
                return Ok(None);
            };
            let mut password_secret = None;
            let mut values = Vec::new();
            for row in &rows {
                let (Some(slot), Some(secret)) =
                    (row.opt_text("slot")?, row.opt_text("secret_id")?)
                else {
                    continue;
                };
                let secret = SecretId::new(secret);
                match FeedSecretSlot::of(slot)? {
                    FeedSecretSlot::Url => {}
                    FeedSecretSlot::Password => password_secret = Some(secret.clone()),
                }
                if let Some(sealed) = row.opt_text("value")? {
                    values.push((secret, SecretValue::of_stored(key, &sealed)));
                }
            }
            Ok(Some(FeedCredentials {
                url: maybe_decrypt(key, Some(feed.text("url")?)).unwrap_or_default(),
                username: feed.opt_text("username")?,
                password: maybe_decrypt(key, feed.opt_text("password")?),
                password_secret,
                values: values.into_iter().collect(),
            }))
        })
    }
}

fn link_of(row: &SqlRow) -> Result<(FeedSecretSlot, SecretRef), StateError> {
    Ok((
        FeedSecretSlot::of(row.text("slot")?)?,
        SecretRef {
            id: row.text("id")?,
            name: row.text("name")?,
        },
    ))
}

// Whether every one of `links` is there to be linked.
pub(super) async fn are_there_tx(
    tx: &mut SqlTx<'_>,
    links: &FeedLinkIds,
) -> Result<bool, StateError> {
    let ids: Vec<_> = links.iter().map(|(_, id)| id.as_str().to_owned()).collect();
    secrets_exist_tx(tx, &ids).await
}

// Has the feed link `links` and nothing else.
pub(super) async fn set_links_tx(
    tx: &mut SqlTx<'_>,
    feed_id: u32,
    links: &FeedLinkIds,
) -> Result<(), StateError> {
    let feed = SqlArg::I64(i64::from(feed_id));
    tx.execute(
        "DELETE FROM rss_feed_secrets WHERE feed_id = {}",
        std::slice::from_ref(&feed),
    )
    .await?;
    let links: Vec<_> = links.iter().collect();
    for chunk in links.chunks(max_rows_for_tx(tx, 3)) {
        let rows = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|(slot, secret)| {
                [
                    feed.clone(),
                    SqlArg::Text(slot.as_str().to_owned()),
                    SqlArg::Text(secret.as_str().to_owned()),
                ]
            })
            .collect();
        tx.execute(
            &format!("INSERT INTO rss_feed_secrets (feed_id, slot, secret_id) VALUES {rows}"),
            &args,
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named() -> NamedSecrets {
        [("Token", SecretId::new("a1"))].into_iter().collect()
    }

    fn saved(url: &str) -> Result<(String, Vec<SecretId>), FeedUrlFault> {
        check_placement(url)?;
        stored_url(url, &named())
    }

    #[test]
    fn a_secret_stands_in_the_path_and_the_query_alone() {
        for url in [
            "https://h.test/{secret:Token}/feed",
            "https://h.test/feed?a={x}&k={secret: token }",
            "http://user:word@h.test:81?{secret:Token}#end",
        ] {
            let (stored, linked) = saved(url).unwrap();
            assert!(stored.contains("{secret:a1}"), "{stored}");
            assert_eq!(linked, [SecretId::new("a1")]);
        }
        use FeedUrlFault::{Misplaced, Unknown, Url};
        for (url, fault) in [
            ("https://{secret:Token}/feed", Misplaced),
            ("https://{secret:Token}.h.test/feed", Misplaced),
            ("https://h.test:{secret:Token}/feed", Misplaced),
            ("https://h.test:8{secret:Token}/feed", Misplaced),
            ("https://{secret:Token}@h.test/feed", Misplaced),
            ("https://user:{secret:Token}@h.test/feed", Misplaced),
            ("https://h.test/feed#{secret:Token}", Misplaced),
            ("https:\\\\{secret:Token}/feed", Misplaced),
            ("h{secret:Token}://h.test/feed", Misplaced),
            ("{secret:Token}", Url),
            ("https://h.test/{secret:Nobody}", Unknown("Nobody".into())),
        ] {
            assert_eq!(saved(url), Err(fault), "{url}");
        }
        let plain = "https://h.test/{a}{secret:}";
        assert_eq!(saved(plain), Ok((plain.into(), vec![])));
    }

    #[test]
    fn a_slot_is_one_word_each_way() {
        for slot in [FeedSecretSlot::Url, FeedSecretSlot::Password] {
            assert_eq!(FeedSecretSlot::from_persisted(slot.as_str()), Some(slot));
        }
        assert_eq!(FeedSecretSlot::from_persisted("title"), None);
    }

    fn filled(url: &str, held: Option<SecretValue>) -> Result<(String, Option<String>), LinkFault> {
        let credentials = FeedCredentials {
            url: url.to_owned(),
            username: Some("user".to_owned()),
            password: None,
            password_secret: Some(SecretId::new("a1")),
            values: held
                .map(|value| (SecretId::new("a1"), value))
                .into_iter()
                .collect(),
        };
        let feed = RssFeedRow {
            scripts: vec![],
            id: 1,
            name: "Feed".into(),
            url: "https://before.test/".into(),
            enabled: true,
            poll_interval_secs: 900,
            username: None,
            password: Some("before".into()),
            default_category: None,
            default_metadata: vec![],
            etag: None,
            last_modified: None,
            last_polled_at: None,
            last_success_at: None,
            last_error: None,
            consecutive_failures: 0,
        };
        credentials.fill(feed).map(|feed| (feed.url, feed.password))
    }

    // A value is escaped where it stands, and is not read for placeholders.
    #[test]
    fn a_feed_is_asked_with_what_its_secrets_hold() {
        let open = |value: &str| Some(SecretValue::Open(value.to_owned()));
        let url = "https://h.test/{secret:a1}?k={secret:a1}&b={b}";
        assert_eq!(
            filled(url, open("a/b?{secret:a1}")),
            Ok((
                "https://h.test/a%2Fb%3F%7Bsecret%3Aa1%7D?k=a%2Fb%3F%7Bsecret%3Aa1%7D&b={b}"
                    .to_owned(),
                Some("a/b?{secret:a1}".to_owned())
            ))
        );
        assert_eq!(filled(url, None), Err(LinkFault::Gone));
        assert_eq!(
            filled(url, Some(SecretValue::Sealed)),
            Err(LinkFault::Sealed)
        );
        assert_eq!(filled(url, open("a\nb")), Err(LinkFault::Unusable));
    }
}
