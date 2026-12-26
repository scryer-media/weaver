// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sources searched for cross-seeds. No answer holds a source's secret,
// nor any text a source or a transport gave, and no refusal repeats any of a
// request: a secret may have been written in it.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use graphql_turbo::{
    Context, Enum, ErrorExtensions, InputObject, MaybeUndefined, Object, Result, SimpleObject,
};
use weaver_server_core::Database;
use weaver_server_core::proxies::{Consumer, LegPath, ProxiesPersistenceQueries};
use weaver_server_core::rss::SearchSourceFault;
use weaver_server_core::rss::search_request::{
    MAX_BODY_BYTES, MAX_HEADER_NAME_BYTES, MAX_HEADER_VALUE_BYTES, MAX_HEADERS, MAX_NAME_CHARS,
    MAX_URL_BYTES, RequestTemplate, TemplateFault, is_secret,
};
use weaver_server_core::torrents::search_sources::{
    AddedSource, CrossSeedSearchSources, EditedSource, LastFault, MAX_SEARCH_SOURCES, SearchFault,
    SearchHeader, SearchMethod, SearchParts, SearchSource, SearchSourceEdit, SearchSourceState,
    SecretEdit, SourceSecret,
};

use super::cross_seed_controls::{left_out, require_cross_seeding};
use crate::auth::{AdminGuard, invalid_input, not_found};
use crate::jobs::types::ms_to_datetime;
use crate::observability::{spawn_blocking_with, state_error};
use crate::proxies::RoutingState;
use crate::rss::RssService;
use crate::selected_field::selected_fields;

fn secs_to_datetime(secs: i64) -> DateTime<Utc> {
    ms_to_datetime(secs.saturating_mul(1_000))
}

/// How a search source is asked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSearchMethod")]
pub enum CrossSeedSearchMethodGql {
    #[default]
    Get,
    Post,
}

impl From<SearchMethod> for CrossSeedSearchMethodGql {
    fn from(method: SearchMethod) -> Self {
        match method {
            SearchMethod::Get => Self::Get,
            SearchMethod::Post => Self::Post,
        }
    }
}

impl From<CrossSeedSearchMethodGql> for SearchMethod {
    fn from(method: CrossSeedSearchMethodGql) -> Self {
        match method {
            CrossSeedSearchMethodGql::Get => Self::Get,
            CrossSeedSearchMethodGql::Post => Self::Post,
        }
    }
}

/// A header a search source is asked with.
#[derive(Clone, SimpleObject)]
#[graphql(name = "CrossSeedSearchHeader")]
pub struct CrossSeedSearchHeaderGql {
    pub name: String,
    /// Its value as written, with `{key}` where the secret goes.
    pub value: String,
}

/// A source searched for cross-seeds, and the request it is asked with.
/// `{query}` in the URL, a header value or the body stands for the words
/// searched for, and `{key}` for the secret.
#[derive(Clone, SimpleObject)]
#[graphql(name = "CrossSeedSearchSource")]
pub struct CrossSeedSearchSourceGql {
    pub id: u32,
    pub name: String,
    pub enabled: bool,
    pub method: CrossSeedSearchMethodGql,
    pub url: String,
    pub headers: Vec<CrossSeedSearchHeaderGql>,
    /// Null for a request with none.
    pub body: Option<String>,
    /// Whether a secret is stored.
    pub has_secret: bool,
    /// Until when it is not asked anything, as it said itself; null when it
    /// may be asked now.
    pub snoozed_until: Option<DateTime<Utc>>,
    /// When the last daily pass over the torrents began on it; null before
    /// the first.
    pub last_sweep_at: Option<DateTime<Utc>>,
    /// The last time it gave no answer since its request or secret was
    /// changed; null for none. A later answer leaves it.
    pub last_fault: Option<CrossSeedSearchSourceFaultGql>,
}

/// A time a search source gave no answer.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "CrossSeedSearchSourceFault")]
pub struct CrossSeedSearchSourceFaultGql {
    pub status: CrossSeedSearchSourceStatusGql,
    /// The HTTP status of an HTTP error.
    pub http_status: Option<u16>,
    pub at: DateTime<Utc>,
}

impl From<LastFault> for CrossSeedSearchSourceFaultGql {
    fn from(LastFault { fault, at }: LastFault) -> Self {
        let (status, http_status) = CrossSeedSearchSourceStatusGql::of(fault);
        Self {
            status,
            http_status,
            at: secs_to_datetime(at),
        }
    }
}

selected_fields! {
    // What a list of sources reads only when it is asked for.
    SearchSourceField of "CrossSeedSearchSource" {
        Headers => "headers",
        Body => "body",
    }
}

impl CrossSeedSearchSourceGql {
    fn of(source: SearchSource, parts: SearchParts, state: SearchSourceState) -> Self {
        let now = Utc::now().timestamp();
        Self {
            id: source.id,
            name: source.name,
            enabled: source.enabled,
            method: source.method.into(),
            url: source.url,
            headers: parts
                .headers
                .into_iter()
                .map(|SearchHeader { name, value }| CrossSeedSearchHeaderGql { name, value })
                .collect(),
            body: parts.body,
            has_secret: source.secret != SourceSecret::None,
            snoozed_until: state
                .snoozed_until
                .filter(|until| *until > now)
                .map(secs_to_datetime),
            last_sweep_at: state.swept_at.map(secs_to_datetime),
            last_fault: state.last_fault.map(Into::into),
        }
    }
}

/// A header to ask a search source with.
#[derive(InputObject)]
#[graphql(name = "CrossSeedSearchHeaderInput")]
pub struct CrossSeedSearchHeaderInput {
    /// A name of at most 128 bytes, given once, and none the connection or a
    /// proxy sets.
    pub name: String,
    /// At most 2000 bytes, on one line.
    pub value: String,
}

/// A source to search for cross-seeds, and the request it is asked with.
/// `{query}` stands for the words searched for and `{key}` for the secret,
/// in the URL, a header value or the body: `{query}` at least once.
#[derive(InputObject)]
#[graphql(name = "CrossSeedSearchSourceInput")]
pub struct CrossSeedSearchSourceInput {
    pub name: String,
    pub enabled: bool,
    #[graphql(default)]
    pub method: CrossSeedSearchMethodGql,
    /// An http or https address, its query included, with no user name,
    /// password or fragment.
    pub url: String,
    /// At most 16.
    #[graphql(default)]
    pub headers: Vec<CrossSeedSearchHeaderInput>,
    /// What a POST sends, of at most 8 KiB, with a Content-Type header that
    /// says what it is. Braces of no placeholder are sent as they are.
    pub body: Option<String>,
    /// Null for none; on an update, the stored one is kept when this is not
    /// given.
    pub secret: MaybeUndefined<String>,
}

// Why a source is refused with `INVALID_INPUT`, given under `reason`.
crate::wire_word::wire_words! {
    SearchSourceReason {
        NameInvalid => "NAME_INVALID",
        TooManySources => "TOO_MANY_SOURCES",
        SecretInvalid => "SECRET_INVALID",
        SecretMissing => "SECRET_MISSING",
        UrlInvalid => "URL_INVALID",
        UrlHasCredentials => "URL_HAS_CREDENTIALS",
        UrlHasFragment => "URL_HAS_FRAGMENT",
        PlaceholderUnknown => "PLACEHOLDER_UNKNOWN",
        QueryMissing => "QUERY_MISSING",
        TooManyHeaders => "TOO_MANY_HEADERS",
        HeaderNameInvalid => "HEADER_NAME_INVALID",
        HeaderNameRefused => "HEADER_NAME_REFUSED",
        HeaderRepeated => "HEADER_REPEATED",
        HeaderValueInvalid => "HEADER_VALUE_INVALID",
        BodyWithoutPost => "BODY_WITHOUT_POST",
        BodyTooLong => "BODY_TOO_LONG",
        ContentTypeMissing => "CONTENT_TYPE_MISSING",
    }
}

impl From<TemplateFault> for SearchSourceReason {
    fn from(fault: TemplateFault) -> Self {
        match fault {
            TemplateFault::Url => Self::UrlInvalid,
            TemplateFault::UrlCredentials => Self::UrlHasCredentials,
            TemplateFault::UrlFragment => Self::UrlHasFragment,
            TemplateFault::Placeholder => Self::PlaceholderUnknown,
            TemplateFault::NoQuery => Self::QueryMissing,
            TemplateFault::TooManyHeaders => Self::TooManyHeaders,
            TemplateFault::HeaderName => Self::HeaderNameInvalid,
            TemplateFault::HeaderRefused => Self::HeaderNameRefused,
            TemplateFault::HeaderRepeated => Self::HeaderRepeated,
            TemplateFault::HeaderValue => Self::HeaderValueInvalid,
            TemplateFault::BodyWithoutPost => Self::BodyWithoutPost,
            TemplateFault::BodyTooLong => Self::BodyTooLong,
            TemplateFault::NoContentType => Self::ContentTypeMissing,
        }
    }
}

impl SearchSourceReason {
    fn refusal(self) -> graphql_turbo::Error {
        let message = match self {
            Self::NameInvalid => {
                format!("a search source's name has 1 to {MAX_NAME_CHARS} characters")
            }
            Self::TooManySources => format!("at most {MAX_SEARCH_SOURCES} search sources are kept"),
            Self::SecretInvalid => {
                "the secret is too long, or holds a control character".to_owned()
            }
            Self::SecretMissing => "the request holds {key}, and there is no secret".to_owned(),
            Self::UrlInvalid => format!(
                "the URL is not an http or https address of at most {MAX_URL_BYTES} bytes with a \
                 host of its own"
            ),
            Self::UrlHasCredentials => "the URL cannot hold a user name or password".to_owned(),
            Self::UrlHasFragment => "the URL cannot hold a fragment".to_owned(),
            Self::PlaceholderUnknown => {
                "the URL and the headers hold no brace but those of {query} and {key}".to_owned()
            }
            Self::QueryMissing => "no part of the request holds {query}".to_owned(),
            Self::TooManyHeaders => format!("at most {MAX_HEADERS} headers are sent"),
            Self::HeaderNameInvalid => {
                format!("a header's name is a token of at most {MAX_HEADER_NAME_BYTES} bytes")
            }
            Self::HeaderNameRefused => {
                "a header the connection or a proxy sets cannot be given".to_owned()
            }
            Self::HeaderRepeated => "a header is given twice".to_owned(),
            Self::HeaderValueInvalid => {
                format!("a header's value is one line of at most {MAX_HEADER_VALUE_BYTES} bytes")
            }
            Self::BodyWithoutPost => "only a POST sends a body".to_owned(),
            Self::BodyTooLong => format!("a body has at most {MAX_BODY_BYTES} bytes"),
            Self::ContentTypeMissing => "a body needs a Content-Type header".to_owned(),
        };
        invalid_input(message).extend_with(|_, extensions| extensions.set("reason", self))
    }
}

impl CrossSeedSearchSourceInput {
    fn edit(self) -> std::result::Result<SearchSourceEdit, SearchSourceReason> {
        let name = self.name.trim().to_owned();
        if name.is_empty() || name.chars().count() > MAX_NAME_CHARS {
            return Err(SearchSourceReason::NameInvalid);
        }
        let secret = match self.secret {
            MaybeUndefined::Undefined => SecretEdit::Keep,
            MaybeUndefined::Null => SecretEdit::Clear,
            MaybeUndefined::Value(secret) => match secret.trim() {
                "" => SecretEdit::Clear,
                secret if !is_secret(secret) => return Err(SearchSourceReason::SecretInvalid),
                secret => SecretEdit::Set(secret.to_owned()),
            },
        };
        let method = SearchMethod::from(self.method);
        let url = self.url.trim().to_owned();
        let headers: Vec<_> = self
            .headers
            .into_iter()
            .map(|CrossSeedSearchHeaderInput { name, value }| SearchHeader { name, value })
            .collect();
        let body = self.body.filter(|body| !body.is_empty());
        let template = RequestTemplate {
            method,
            url: &url,
            headers: &headers,
            body: body.as_deref(),
        };
        template.check()?;
        let needs_secret = template.holds_key();
        Ok(SearchSourceEdit {
            name,
            enabled: self.enabled,
            method,
            url,
            headers,
            body,
            secret,
            needs_secret,
        })
    }
}

/// What a search source was found to be when it was asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSearchSourceStatus")]
pub enum CrossSeedSearchSourceStatusGql {
    /// It answered a search with a feed.
    Ok,
    /// Its stored secret does not open with this instance's key.
    SecretSealed,
    /// Its request holds a secret, and none is stored.
    SecretMissing,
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
    /// Its request, or one it redirects to, cannot be made.
    BadUrl,
    /// It does not take the secret.
    Unauthorized,
    /// It answered with an HTTP error.
    HttpError,
    /// Its answer is over the bound of one.
    TooLarge,
    /// Its answer is not a feed.
    NotAFeed,
    /// It refused the request.
    Refused,
    /// Its answer could not be gone through.
    Unread,
    /// One this version does not know.
    Unknown,
}

impl CrossSeedSearchSourceStatusGql {
    // What `fault` is, and the HTTP status of an HTTP error.
    fn of(fault: SearchFault) -> (Self, Option<u16>) {
        let status = match fault {
            SearchFault::SecretSealed => Self::SecretSealed,
            SearchFault::SecretMissing => Self::SecretMissing,
            SearchFault::RateLimited => Self::RateLimited,
            SearchFault::NoRoute => Self::NoRoute,
            SearchFault::RoutesChanging => Self::RoutesChanging,
            SearchFault::Resolve => Self::NameUnresolved,
            SearchFault::AddressRefused => Self::AddressRefused,
            SearchFault::Tls => Self::TlsFailed,
            SearchFault::TimedOut => Self::TimedOut,
            SearchFault::Connection => Self::ConnectionFailed,
            SearchFault::Url => Self::BadUrl,
            SearchFault::Unauthorized => Self::Unauthorized,
            SearchFault::Status(status) => return (Self::HttpError, status),
            SearchFault::TooLarge | SearchFault::TooMany => Self::TooLarge,
            SearchFault::Malformed => Self::NotAFeed,
            SearchFault::Refused => Self::Refused,
            SearchFault::Unread => Self::Unread,
            SearchFault::Unknown => Self::Unknown,
        };
        (status, None)
    }
}

/// Whether the search sources can be asked, on the cross-seed search route
/// and no other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSearchRoute")]
pub enum CrossSeedSearchRouteGql {
    Open,
    /// No route was saved for it: nothing is asked before one is.
    NotSaved,
    /// Its route is closed, down or being changed.
    Down,
}

impl CrossSeedSearchRouteGql {
    pub(crate) async fn read(ctx: &Context<'_>) -> Result<Self> {
        let consumer = Consumer::CrossSeedSearch;
        let db = ctx.data::<Database>()?.clone();
        let saved =
            spawn_blocking_with(move || db.saved_routing_policy(consumer), state_error).await?;
        let Some(route) = saved.map(|policy| policy.route()) else {
            return Ok(Self::NotSaved);
        };
        let closed = route.legs.iter().all(|leg| match &leg.path {
            LegPath::Direct => false,
            LegPath::Ladder {
                rungs,
                direct_fallback,
            } => rungs.is_empty() && !direct_fallback,
        });
        // One being changed has no state: nothing leaves on it now.
        Ok(match crate::proxies::status_for(ctx, consumer) {
            Ok(status) if !closed => match status.state {
                RoutingState::Idle | RoutingState::Proxy | RoutingState::Direct => Self::Open,
                RoutingState::Blocked => Self::Down,
            },
            Ok(_) | Err(_) => Self::Down,
        })
    }
}

/// What came of searching a source for one fixed word.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "CrossSeedSearchSourceTest")]
pub struct CrossSeedSearchSourceTestGql {
    pub status: CrossSeedSearchSourceStatusGql,
    /// How many results its feed held; null for no feed.
    pub items: Option<u32>,
    /// The HTTP status of an HTTP error.
    pub http_status: Option<u16>,
    /// Until when it is not asked anything.
    pub snoozed_until: Option<DateTime<Utc>>,
}

impl CrossSeedSearchSourceTestGql {
    // None for one that is gone or could not be read.
    fn of(tested: std::result::Result<usize, SearchSourceFault>) -> Result<Self> {
        use CrossSeedSearchSourceStatusGql as Status;
        let (mut items, mut http_status, mut snoozed_until) = (None, None, None);
        let status = match tested {
            Ok(found) => {
                items = Some(u32::try_from(found).unwrap_or(u32::MAX));
                Status::Ok
            }
            Err(SearchSourceFault::NotInBuild(refused)) => return Err(left_out(refused)),
            Err(SearchSourceFault::Gone) => return Err(gone()),
            Err(SearchSourceFault::Store) => {
                return Err(crate::auth::internal_error("the database did not answer"));
            }
            Err(fault @ SearchSourceFault::Unread) => {
                return Err(crate::auth::internal_error(fault.to_string()));
            }
            Err(SearchSourceFault::SecretSealed) => Status::SecretSealed,
            Err(SearchSourceFault::SecretMissing) => Status::SecretMissing,
            Err(SearchSourceFault::Snoozed(until)) => {
                snoozed_until = Some(secs_to_datetime(until));
                Status::Snoozed
            }
            Err(SearchSourceFault::RateLimited) => Status::RateLimited,
            Err(SearchSourceFault::NoRoute) => Status::NoRoute,
            Err(SearchSourceFault::RoutesChanging) => Status::RoutesChanging,
            Err(SearchSourceFault::Resolve) => Status::NameUnresolved,
            Err(SearchSourceFault::AddressRefused) => Status::AddressRefused,
            Err(SearchSourceFault::Tls) => Status::TlsFailed,
            Err(SearchSourceFault::TimedOut) => Status::TimedOut,
            Err(SearchSourceFault::Connection) => Status::ConnectionFailed,
            Err(SearchSourceFault::Url) => Status::BadUrl,
            Err(SearchSourceFault::Unauthorized) => Status::Unauthorized,
            Err(SearchSourceFault::Status(status)) => {
                http_status = Some(status);
                Status::HttpError
            }
            Err(SearchSourceFault::TooLarge | SearchSourceFault::TooMany) => Status::TooLarge,
            Err(SearchSourceFault::Malformed) => Status::NotAFeed,
            Err(SearchSourceFault::Refused) => Status::Refused,
        };
        Ok(Self {
            status,
            items,
            http_status,
            snoozed_until,
        })
    }
}

fn gone() -> graphql_turbo::Error {
    not_found("there is no such search source")
}

// Source `id` as it is stored. None when there is none.
fn read(db: &Database, id: u32) -> Result<Option<CrossSeedSearchSourceGql>> {
    let Some(source) = db.cross_seed_search_source(id).map_err(state_error)? else {
        return Ok(None);
    };
    let parts = db.cross_seed_search_parts(&[id]).map_err(state_error)?;
    let parts = parts.into_values().next().unwrap_or_default();
    let state = db.cross_seed_search_source_state(id).map_err(state_error)?;
    Ok(Some(CrossSeedSearchSourceGql::of(source, parts, state)))
}

#[derive(Default)]
pub struct CrossSeedSearchSourcesQuery;

#[Object]
impl CrossSeedSearchSourcesQuery {
    /// Every source searched for cross-seeds: at most 100.
    #[graphql(guard = "AdminGuard")]
    async fn cross_seed_search_sources(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Vec<CrossSeedSearchSourceGql>> {
        let with_parts = SearchSourceField::any_asked(&ctx.look_ahead());
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || {
                let mut states = db.cross_seed_search_source_states()?;
                let sources = db.cross_seed_search_sources()?;
                let mut parts = if with_parts {
                    let ids: Vec<_> = sources.iter().map(|source| source.id).collect();
                    db.cross_seed_search_parts(&ids)?
                } else {
                    BTreeMap::new()
                };
                Ok::<_, weaver_server_core::StateError>(
                    sources
                        .into_iter()
                        .map(|source| {
                            let state = states.remove(&source.id).unwrap_or_default();
                            let parts = parts.remove(&source.id).unwrap_or_default();
                            CrossSeedSearchSourceGql::of(source, parts, state)
                        })
                        .collect(),
                )
            },
            state_error,
        )
        .await
    }

    /// One source searched for cross-seeds; null when there is none of `id`.
    #[graphql(guard = "AdminGuard")]
    async fn cross_seed_search_source(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<Option<CrossSeedSearchSourceGql>> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || read(&db, id), |error| error).await
    }
}

#[derive(Default)]
pub struct CrossSeedSearchSourcesMutation;

#[Object]
impl CrossSeedSearchSourcesMutation {
    /// Add a source to search for cross-seeds. It is searched once the
    /// `crossSeedSearch` setting is on. A build without cross-seeding refuses
    /// this and every other change to a source, and a test of one
    /// (`NOT_IN_BUILD`).
    #[graphql(guard = "AdminGuard")]
    async fn add_cross_seed_search_source(
        &self,
        ctx: &Context<'_>,
        input: CrossSeedSearchSourceInput,
    ) -> Result<CrossSeedSearchSourceGql> {
        require_cross_seeding(ctx).await?;
        let edit = input.edit().map_err(SearchSourceReason::refusal)?;
        let db = ctx.data::<Database>()?.clone();
        let added = spawn_blocking_with(
            move || match db.add_cross_seed_search_source(edit).map_err(state_error)? {
                AddedSource::Added(id) => read(&db, id)?.ok_or_else(gone),
                AddedSource::Full => Err(SearchSourceReason::TooManySources.refusal()),
                AddedSource::NoSecret => Err(SearchSourceReason::SecretMissing.refusal()),
            },
            |error| error,
        )
        .await?;
        ctx.data::<RssService>()?.search_changed();
        Ok(added)
    }

    /// Change a search source. One given another request or secret is no
    /// longer snoozed, and its last fault is forgotten.
    #[graphql(guard = "AdminGuard")]
    async fn update_cross_seed_search_source(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: CrossSeedSearchSourceInput,
    ) -> Result<CrossSeedSearchSourceGql> {
        require_cross_seeding(ctx).await?;
        let edit = input.edit().map_err(SearchSourceReason::refusal)?;
        let db = ctx.data::<Database>()?.clone();
        let changed = spawn_blocking_with(
            move || match db
                .edit_cross_seed_search_source(id, edit)
                .map_err(state_error)?
            {
                EditedSource::Edited => read(&db, id)?.ok_or_else(gone),
                EditedSource::Gone => Err(gone()),
                EditedSource::NoSecret => Err(SearchSourceReason::SecretMissing.refusal()),
            },
            |error| error,
        )
        .await?;
        ctx.data::<RssService>()?.search_changed();
        Ok(changed)
    }

    /// Delete a search source, with what was asked of it. The cross-seeds it
    /// found stay.
    #[graphql(guard = "AdminGuard")]
    async fn delete_cross_seed_search_source(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        require_cross_seeding(ctx).await?;
        let db = ctx.data::<Database>()?.clone();
        let deleted =
            spawn_blocking_with(move || db.delete_cross_seed_search_source(id), state_error)
                .await?;
        if !deleted {
            return Err(gone());
        }
        ctx.data::<RssService>()?.search_changed();
        Ok(true)
    }

    /// Search a source for one fixed word, on the cross-seed search route.
    /// Nothing found is fetched. One that asked not to be asked anything for
    /// now is not asked.
    #[graphql(guard = "AdminGuard")]
    async fn test_cross_seed_search_source(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<CrossSeedSearchSourceTestGql> {
        CrossSeedSearchSourceTestGql::of(ctx.data::<RssService>()?.test_source(id).await)
    }
}
