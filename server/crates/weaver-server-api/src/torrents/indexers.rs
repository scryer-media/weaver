// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The indexers searched for cross-seeds. No answer holds an indexer's key,
// nor any text an indexer or a transport gave.

use async_graphql::{Context, Enum, InputObject, MaybeUndefined, Object, Result, SimpleObject};
use chrono::{DateTime, Utc};
use reqwest::Url;
use weaver_server_core::Database;
use weaver_server_core::rss::IndexerFault;
use weaver_server_core::torrents::indexers::{
    ApiKey, CrossSeedIndexers, Indexer, IndexerCaps, IndexerEdit, IndexerState, KeyEdit,
    MAX_INDEXER_CATEGORIES, MAX_INDEXERS,
};

use crate::auth::{AdminGuard, invalid_input, not_found};
use crate::jobs::types::ms_to_datetime;
use crate::observability::{spawn_blocking_with, state_error};
use crate::rss::RssService;

// The most characters of an indexer's name, and of its URL and its key.
const MAX_NAME_CHARS: usize = 200;
const MAX_TEXT_CHARS: usize = 2_000;

fn secs_to_datetime(secs: i64) -> DateTime<Utc> {
    ms_to_datetime(secs.saturating_mul(1_000))
}

/// An indexer searched for cross-seeds.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "CrossSeedIndexer")]
pub struct CrossSeedIndexerGql {
    pub id: u32,
    pub name: String,
    /// Where it is asked, without its API key.
    pub url: String,
    /// Whether it is asked with an API key.
    pub has_api_key: bool,
    pub enabled: bool,
    /// The categories a search is limited to; none for all.
    pub categories: Vec<u32>,
    /// Until when it is not asked anything, as it said itself; null when it
    /// may be asked now.
    pub snoozed_until: Option<DateTime<Utc>>,
    /// When the last daily pass over the torrents began on it; null before
    /// the first.
    pub last_sweep_at: Option<DateTime<Utc>>,
}

impl CrossSeedIndexerGql {
    fn of(indexer: Indexer, state: IndexerState) -> Self {
        let now = Utc::now().timestamp();
        Self {
            id: indexer.id,
            name: indexer.name,
            url: indexer.url,
            has_api_key: indexer.api_key != ApiKey::None,
            enabled: indexer.enabled,
            categories: indexer.categories,
            snoozed_until: state
                .snoozed_until
                .filter(|until| *until > now)
                .map(secs_to_datetime),
            last_sweep_at: state.swept_at.map(secs_to_datetime),
        }
    }
}

/// An indexer to search for cross-seeds.
#[derive(InputObject)]
#[graphql(name = "CrossSeedIndexerInput")]
pub struct CrossSeedIndexerInput {
    pub name: String,
    /// Its Torznab address, http or https, with no query: the API key is
    /// given apart.
    pub url: String,
    /// Null for none; on an update, the stored one is kept when this is not
    /// given.
    pub api_key: MaybeUndefined<String>,
    pub enabled: bool,
    /// The categories a search is limited to; none for all.
    #[graphql(default)]
    pub categories: Vec<u32>,
}

impl CrossSeedIndexerInput {
    fn edit(self) -> Result<IndexerEdit> {
        let name = self.name.trim().to_owned();
        if name.is_empty() || name.chars().count() > MAX_NAME_CHARS {
            return Err(invalid_input(format!(
                "an indexer's name has 1 to {MAX_NAME_CHARS} characters"
            )));
        }
        let api_key = match self.api_key {
            MaybeUndefined::Undefined => KeyEdit::Keep,
            MaybeUndefined::Null => KeyEdit::Clear,
            MaybeUndefined::Value(key) => match key.trim() {
                "" => KeyEdit::Clear,
                key if key.chars().count() > MAX_TEXT_CHARS => {
                    return Err(invalid_input("the indexer's API key is too long"));
                }
                key => KeyEdit::Set(key.to_owned()),
            },
        };
        let mut categories = self.categories;
        categories.sort_unstable();
        categories.dedup();
        if categories.len() > MAX_INDEXER_CATEGORIES {
            return Err(invalid_input(format!(
                "an indexer is limited to at most {MAX_INDEXER_CATEGORIES} categories"
            )));
        }
        Ok(IndexerEdit {
            name,
            url: indexer_url(&self.url)?,
            api_key,
            enabled: self.enabled,
            categories,
        })
    }
}

// The address of an indexer. A refusal repeats none of it: a query pasted
// along with it holds the key.
fn indexer_url(text: &str) -> Result<String> {
    let text = text.trim();
    let url = (text.len() <= MAX_TEXT_CHARS)
        .then(|| Url::parse(text).ok())
        .flatten()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.host().is_some())
        .ok_or_else(|| invalid_input("the indexer's URL is not an http or https address"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(invalid_input(
            "the indexer's URL cannot hold a user name or password",
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(invalid_input(
            "the indexer's URL cannot hold a query: give its API key apart",
        ));
    }
    Ok(url.into())
}

/// What an indexer was found to be when it was asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedIndexerStatus")]
pub enum CrossSeedIndexerStatusGql {
    /// It answers searches.
    Ok,
    /// Its stored API key does not open with this instance's key.
    KeySealed,
    /// It asked not to be asked anything for now, and was not.
    Snoozed,
    /// It said that too much was asked of it.
    RateLimited,
    /// The cross-seed search route is closed or down.
    NoRoute,
    /// The routes are being changed.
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
    /// It does not take the API key.
    Unauthorized,
    /// It answered with an HTTP error.
    HttpError,
    /// Its answer is over the bound of one.
    TooLarge,
    /// Its answer is not one of a Torznab indexer.
    NotTorznab,
    /// It refused the request.
    Refused,
    /// It answers no search.
    NoSearch,
}

/// What came of asking an indexer what it answers.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "CrossSeedIndexerTest")]
pub struct CrossSeedIndexerTestGql {
    pub status: CrossSeedIndexerStatusGql,
    /// The HTTP status of an HTTP error.
    pub http_status: Option<u16>,
    /// Until when it is not asked anything.
    pub snoozed_until: Option<DateTime<Utc>>,
    /// Whether it answers searches for episodes and seasons.
    pub searches_tv: bool,
    /// Whether it answers searches for films.
    pub searches_movies: bool,
}

impl CrossSeedIndexerTestGql {
    // None for one that is gone or could not be read.
    fn of(tested: std::result::Result<IndexerCaps, IndexerFault>) -> Result<Self> {
        use CrossSeedIndexerStatusGql as Status;
        let (mut http_status, mut snoozed_until) = (None, None);
        let status = match tested {
            Ok(caps) => {
                return Ok(Self {
                    status: Status::Ok,
                    http_status: None,
                    snoozed_until: None,
                    searches_tv: caps.tv_search,
                    searches_movies: caps.movie_search,
                });
            }
            Err(IndexerFault::Gone) => return Err(gone()),
            Err(IndexerFault::Store) => {
                return Err(crate::auth::internal_error("the database did not answer"));
            }
            Err(fault @ IndexerFault::Unread) => {
                return Err(crate::auth::internal_error(fault.to_string()));
            }
            Err(IndexerFault::KeySealed) => Status::KeySealed,
            Err(IndexerFault::Snoozed(until)) => {
                snoozed_until = Some(secs_to_datetime(until));
                Status::Snoozed
            }
            Err(IndexerFault::RateLimited) => Status::RateLimited,
            Err(IndexerFault::NoRoute) => Status::NoRoute,
            Err(IndexerFault::RoutesChanging) => Status::RoutesChanging,
            Err(IndexerFault::Resolve) => Status::NameUnresolved,
            Err(IndexerFault::AddressRefused) => Status::AddressRefused,
            Err(IndexerFault::Tls) => Status::TlsFailed,
            Err(IndexerFault::TimedOut) => Status::TimedOut,
            Err(IndexerFault::Connection) => Status::ConnectionFailed,
            Err(IndexerFault::Url) => Status::BadUrl,
            Err(IndexerFault::Unauthorized) => Status::Unauthorized,
            Err(IndexerFault::Status(status)) => {
                http_status = Some(status);
                Status::HttpError
            }
            Err(IndexerFault::TooLarge | IndexerFault::TooMany) => Status::TooLarge,
            Err(IndexerFault::Malformed) => Status::NotTorznab,
            Err(IndexerFault::Refused) => Status::Refused,
            Err(IndexerFault::NoSearch) => Status::NoSearch,
        };
        Ok(Self {
            status,
            http_status,
            snoozed_until,
            searches_tv: false,
            searches_movies: false,
        })
    }
}

fn gone() -> async_graphql::Error {
    not_found("there is no such indexer")
}

// The indexer `id` as it is stored.
fn read(db: &Database, id: u32) -> Result<CrossSeedIndexerGql> {
    let indexer = db
        .cross_seed_indexer(id)
        .map_err(state_error)?
        .ok_or_else(gone)?;
    let state = db.cross_seed_indexer_state(id).map_err(state_error)?;
    Ok(CrossSeedIndexerGql::of(indexer, state))
}

#[derive(Default)]
pub struct CrossSeedIndexersQuery;

#[Object]
impl CrossSeedIndexersQuery {
    /// Every indexer searched for cross-seeds: at most 100.
    #[graphql(guard = "AdminGuard")]
    async fn cross_seed_indexers(&self, ctx: &Context<'_>) -> Result<Vec<CrossSeedIndexerGql>> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || {
                let mut states = db.cross_seed_indexer_states()?;
                Ok::<_, weaver_server_core::StateError>(
                    db.cross_seed_indexers()?
                        .into_iter()
                        .map(|indexer| {
                            let state = states.remove(&indexer.id).unwrap_or_default();
                            CrossSeedIndexerGql::of(indexer, state)
                        })
                        .collect(),
                )
            },
            state_error,
        )
        .await
    }
}

#[derive(Default)]
pub struct CrossSeedIndexersMutation;

#[Object]
impl CrossSeedIndexersMutation {
    /// Add an indexer to search for cross-seeds. It is searched once the
    /// `crossSeedSearch` setting is on.
    #[graphql(guard = "AdminGuard")]
    async fn add_cross_seed_indexer(
        &self,
        ctx: &Context<'_>,
        input: CrossSeedIndexerInput,
    ) -> Result<CrossSeedIndexerGql> {
        let edit = input.edit()?;
        let db = ctx.data::<Database>()?.clone();
        let added = spawn_blocking_with(
            move || {
                let id = db
                    .add_cross_seed_indexer(edit)
                    .map_err(state_error)?
                    .ok_or_else(|| {
                        invalid_input(format!("at most {MAX_INDEXERS} indexers are kept"))
                    })?;
                read(&db, id)
            },
            |error| error,
        )
        .await?;
        ctx.data::<RssService>()?.search_changed();
        Ok(added)
    }

    /// Change an indexer. One given another URL or API key is asked anew
    /// what it answers, and is no longer snoozed.
    #[graphql(guard = "AdminGuard")]
    async fn update_cross_seed_indexer(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: CrossSeedIndexerInput,
    ) -> Result<CrossSeedIndexerGql> {
        let edit = input.edit()?;
        let db = ctx.data::<Database>()?.clone();
        let changed = spawn_blocking_with(
            move || {
                if !db.edit_cross_seed_indexer(id, edit).map_err(state_error)? {
                    return Err(gone());
                }
                read(&db, id)
            },
            |error| error,
        )
        .await?;
        ctx.data::<RssService>()?.search_changed();
        Ok(changed)
    }

    /// Delete an indexer, with what was asked of it. The cross-seeds it
    /// found stay.
    #[graphql(guard = "AdminGuard")]
    async fn delete_cross_seed_indexer(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        let db = ctx.data::<Database>()?.clone();
        let deleted =
            spawn_blocking_with(move || db.delete_cross_seed_indexer(id), state_error).await?;
        if !deleted {
            return Err(gone());
        }
        ctx.data::<RssService>()?.search_changed();
        Ok(true)
    }

    /// Ask an indexer what it answers, on the cross-seed search route. One
    /// that asked not to be asked anything for now is not asked.
    #[graphql(guard = "AdminGuard")]
    async fn test_cross_seed_indexer(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<CrossSeedIndexerTestGql> {
        CrossSeedIndexerTestGql::of(ctx.data::<RssService>()?.test_indexer(id).await)
    }
}
