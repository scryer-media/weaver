// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sources searched for cross-seeds. No answer holds a source's secret,
// nor any text a source or a transport gave, and no refusal repeats any of a
// request: a secret may have been written in it.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use graphql_turbo::{
    Context, Enum, ErrorExtensions, InputObject, MaybeUndefined, Object, Result, SimpleObject,
};
use weaver_server_core::Database;
use weaver_server_core::proxies::{
    Consumer, I2pAddressFault, LegPath, ProxiesPersistenceQueries, i2p_address_fault,
};
use weaver_server_core::rss::search_request::{
    MAX_BODY_BYTES, MAX_HEADER_NAME_BYTES, MAX_HEADER_VALUE_BYTES, MAX_HEADERS, MAX_NAME_CHARS,
    MAX_URL_BYTES, RequestTemplate, TemplateFault, linked_secrets, shown,
};
use weaver_server_core::rss::{SearchSourceFault, SearchTimings};
use weaver_server_core::secrets::{
    NamedSecrets, PostProcessingSecretsQueries, SecretId, SecretValue, directs_secret, is_secret,
    moved,
};
use weaver_server_core::torrents::search_sources::{
    AddedSource, CrossSeedSearchSources, EditedSource, LastFault, MAX_SEARCH_SOURCES, SearchFault,
    SearchHeader, SearchMethod, SearchParts, SearchSource, SearchSourceEdit, SearchSourceState,
    SecretEdit, SourceSecret,
};

use super::cross_seed_controls::{not_on, require_search_sources};
use crate::auth::{AdminGuard, invalid_input, not_found, require_fresh_admin};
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
    /// Its value as written, with `{key}` where the secret goes and
    /// `{secret:NAME}` where a named one does.
    pub value: String,
}

/// A source searched for cross-seeds, and the request it is asked with.
/// `{query}` in the URL, a header value or the body stands for the words
/// searched for, `{key}` for the secret, and `{secret:NAME}` for the named
/// secret it links.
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
    // `names` holds the name of every secret it links.
    fn of(
        source: SearchSource,
        parts: SearchParts,
        state: SearchSourceState,
        names: &BTreeMap<SecretId, String>,
    ) -> Self {
        let now = Utc::now().timestamp();
        Self {
            id: source.id,
            name: source.name,
            enabled: source.enabled,
            method: source.method.into(),
            url: shown(&source.url, names),
            headers: parts
                .headers
                .into_iter()
                .map(|SearchHeader { name, value }| CrossSeedSearchHeaderGql {
                    name,
                    value: shown(&value, names),
                })
                .collect(),
            body: parts.body.map(|body| shown(&body, names)),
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
/// `{query}` stands for the words searched for, `{key}` for the secret and
/// `{secret:NAME}` for the named secret of that name, in the URL past its host
/// and port, a header value or the body: `{query}` at least once.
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
        SecretUnknown => "SECRET_UNKNOWN",
        I2pHostOffI2p => "I2P_HOST_OFF_I2P",
        OtherHostOnI2p => "OTHER_HOST_ON_I2P",
        HttpsOnI2p => "HTTPS_ON_I2P",
    }
}

impl From<I2pAddressFault> for SearchSourceReason {
    fn from(fault: I2pAddressFault) -> Self {
        match fault {
            I2pAddressFault::HostOffI2p => Self::I2pHostOffI2p,
            I2pAddressFault::OtherHostOnI2p => Self::OtherHostOnI2p,
            I2pAddressFault::HttpsOnI2p => Self::HttpsOnI2p,
        }
    }
}

// Why a source is refused, and the name of the named secret it is refused
// for: `name` beside `reason`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SearchSourceRefusal {
    reason: SearchSourceReason,
    secret: Option<String>,
}

impl From<SearchSourceReason> for SearchSourceRefusal {
    fn from(reason: SearchSourceReason) -> Self {
        Self {
            reason,
            secret: None,
        }
    }
}

impl From<TemplateFault> for SearchSourceRefusal {
    fn from(fault: TemplateFault) -> Self {
        let secret = match &fault {
            TemplateFault::SecretUnknown(name) => Some(name.clone()),
            TemplateFault::Url
            | TemplateFault::UrlCredentials
            | TemplateFault::UrlFragment
            | TemplateFault::Placeholder
            | TemplateFault::NoQuery
            | TemplateFault::TooManyHeaders
            | TemplateFault::HeaderName
            | TemplateFault::HeaderRefused
            | TemplateFault::HeaderRepeated
            | TemplateFault::HeaderValue
            | TemplateFault::BodyWithoutPost
            | TemplateFault::BodyTooLong
            | TemplateFault::NoContentType => None,
        };
        Self {
            reason: fault.into(),
            secret,
        }
    }
}

impl SearchSourceRefusal {
    fn refusal(self) -> graphql_turbo::Error {
        let refused = self.reason.refusal();
        match self.secret {
            Some(name) => {
                refused.extend_with(|_, extensions| extensions.set("name", name.as_str()))
            }
            None => refused,
        }
    }
}

impl From<TemplateFault> for SearchSourceReason {
    fn from(fault: TemplateFault) -> Self {
        match fault {
            TemplateFault::SecretUnknown(_) => Self::SecretUnknown,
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
                "the secret is too long, holds a control character or does not open".to_owned()
            }
            Self::SecretMissing => "the request holds {key}, and there is no secret".to_owned(),
            Self::UrlInvalid => format!(
                "the URL is not an http or https address of at most {MAX_URL_BYTES} bytes with a \
                 host of its own"
            ),
            Self::UrlHasCredentials => "the URL cannot hold a user name or password".to_owned(),
            Self::UrlHasFragment => "the URL cannot hold a fragment".to_owned(),
            Self::PlaceholderUnknown => {
                "the URL and the headers hold no brace but those of {query}, {key} and \
                 {secret:NAME}"
                    .to_owned()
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
            Self::SecretUnknown => "no secret has the name the request links".to_owned(),
            Self::I2pHostOffI2p => "the URL names an I2P host, and the cross-seed search route \
                                    does not end at an I2P proxy"
                .to_owned(),
            Self::OtherHostOnI2p => "the cross-seed search route ends at an I2P proxy, and the \
                                     URL names no I2P host"
                .to_owned(),
            Self::HttpsOnI2p => "an I2P host is reached over http, not https".to_owned(),
        };
        invalid_input(message).extend_with(|_, extensions| extensions.set("reason", self))
    }
}

impl CrossSeedSearchSourceInput {
    // Its request, as it was written.
    fn written(&self) -> (SearchMethod, String, Vec<SearchHeader>, Option<String>) {
        let headers = self.headers.iter().map(|header| SearchHeader {
            name: header.name.clone(),
            value: header.value.clone(),
        });
        (
            SearchMethod::from(self.method),
            self.url.trim().to_owned(),
            headers.collect(),
            self.body.clone().filter(|body| !body.is_empty()),
        )
    }

    // What it makes of a source, once the secrets it links are found in
    // `find`, which is given their names.
    fn edit(self, find: impl FnOnce(&[&str]) -> Result<NamedSecrets>) -> Result<SearchSourceEdit> {
        let (method, url, headers, body) = self.written();
        let written = RequestTemplate {
            method,
            url: &url,
            headers: &headers,
            body: body.as_deref(),
        };
        let named = find(&written.secret_names())?;
        self.linked_edit(&written, &named)
            .map_err(SearchSourceRefusal::refusal)
    }

    fn linked_edit(
        self,
        written: &RequestTemplate<'_>,
        named: &NamedSecrets,
    ) -> std::result::Result<SearchSourceEdit, SearchSourceRefusal> {
        let name = self.name.trim().to_owned();
        if name.is_empty() || name.chars().count() > MAX_NAME_CHARS {
            return Err(SearchSourceReason::NameInvalid.into());
        }
        let secret = match self.secret {
            MaybeUndefined::Undefined => SecretEdit::Keep,
            MaybeUndefined::Null => SecretEdit::Clear,
            MaybeUndefined::Value(secret) => match secret.trim() {
                "" => SecretEdit::Clear,
                secret if !is_secret(secret) => {
                    return Err(SearchSourceReason::SecretInvalid.into());
                }
                secret => SecretEdit::Set(secret.to_owned()),
            },
        };
        let parts = written.to_stored(named)?;
        let template = RequestTemplate {
            method: written.method,
            url: &parts.url,
            headers: &parts.headers,
            body: parts.body.as_deref(),
        };
        template.check()?;
        let needs_secret = template.holds_key();
        Ok(SearchSourceEdit {
            name,
            enabled: self.enabled,
            method: written.method,
            url: parts.url,
            headers: parts.headers,
            body: parts.body,
            secret,
            needs_secret,
            linked: parts.secrets,
        })
    }
}

// `url`, a checked request's, is one the cross-seed search route can ask. Its
// host is as written: a placeholder stands in its path and query alone.
fn check_host(url: &str, on_i2p: bool) -> Result<()> {
    let url = reqwest::Url::parse(url).map_err(|_| SearchSourceReason::UrlInvalid.refusal())?;
    match i2p_address_fault(&url, on_i2p) {
        Some(fault) => Err(SearchSourceReason::from(fault).refusal()),
        None => Ok(()),
    }
}

// What `input` makes of the source `id`, or of a new one, asked over a route
// that ends at an I2P proxy when `on_i2p`, and whether only who may change
// secrets may save it: it links a named secret that source does not,
// or has one sent to another scheme, host or port than that source is asked at.
fn prepare(
    db: &Database,
    id: Option<u32>,
    input: CrossSeedSearchSourceInput,
    on_i2p: bool,
) -> Result<(SearchSourceEdit, bool)> {
    let edit = input.edit(|names| db.secrets_named(names).map_err(state_error))?;
    check_host(&edit.url, on_i2p)?;
    // Each is one a request can be filled with, as the source's own is.
    let values = db.secret_values(&edit.linked).map_err(state_error)?;
    for id in &edit.linked {
        match values.get(id) {
            Some(SecretValue::Open(value)) if is_secret(value) => {}
            Some(SecretValue::Open(_) | SecretValue::Sealed) => {
                return Err(SearchSourceReason::SecretInvalid.refusal());
            }
            None => return Err(SearchSourceReason::SecretUnknown.refusal()),
        }
    }
    let before = match id {
        Some(id) if !edit.linked.is_empty() => db
            .cross_seed_search_source_linked(id)
            .map_err(state_error)?,
        Some(_) | None => None,
    };
    let elsewhere = before
        .as_ref()
        .is_none_or(|before| moved(&before.url, &edit.url));
    let held = before.iter().flat_map(|before| &before.secrets);
    let directs_secret = directs_secret(held, &edit.linked, elsewhere);
    Ok((edit, directs_secret))
}

// Saves `input` as a new source, or over the one of `id`. Where a named secret
// is sent is changed only by who may change secrets.
async fn save(
    ctx: &Context<'_>,
    id: Option<u32>,
    input: CrossSeedSearchSourceInput,
) -> Result<CrossSeedSearchSourceGql> {
    require_search_sources(ctx).await?;
    let db = ctx.data::<Database>()?.clone();
    let on_i2p = {
        let runtime = crate::proxies::runtime(ctx)?;
        let policy = runtime.policy(Consumer::CrossSeedSearch);
        runtime.network.policy_ends_in_i2p(&policy)
    };
    let (edit, needs_fresh_admin) = {
        let db = db.clone();
        spawn_blocking_with(move || prepare(&db, id, input, on_i2p), |error| error).await?
    };
    if needs_fresh_admin {
        require_fresh_admin(ctx).await?;
    }
    let saved = spawn_blocking_with(
        move || {
            let id = match id {
                None => match db.add_cross_seed_search_source(edit).map_err(state_error)? {
                    AddedSource::Added(id) => id,
                    AddedSource::Full => {
                        return Err(SearchSourceReason::TooManySources.refusal());
                    }
                    AddedSource::NoSecret => {
                        return Err(SearchSourceReason::SecretMissing.refusal());
                    }
                    AddedSource::LinkedGone => {
                        return Err(SearchSourceReason::SecretUnknown.refusal());
                    }
                },
                Some(id) => match db
                    .edit_cross_seed_search_source(id, edit)
                    .map_err(state_error)?
                {
                    EditedSource::Edited => id,
                    EditedSource::Gone => return Err(gone()),
                    EditedSource::NoSecret => {
                        return Err(SearchSourceReason::SecretMissing.refusal());
                    }
                    EditedSource::LinkedGone => {
                        return Err(SearchSourceReason::SecretUnknown.refusal());
                    }
                },
            };
            read(&db, id)?.ok_or_else(gone)
        },
        |error| error,
    )
    .await?;
    ctx.data::<RssService>()?.search_changed();
    Ok(saved)
}

/// What a search source was found to be when it was asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSearchSourceStatus")]
pub enum CrossSeedSearchSourceStatusGql {
    /// It answered a search with a feed.
    Ok,
    /// Its stored secret, or a named one it links, does not open with this
    /// instance's key.
    SecretSealed,
    /// Its request holds a secret, and none is stored, or links a named one
    /// that is gone.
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
            SearchFault::I2pHostOffI2p => Self::I2pHostOffI2p,
            SearchFault::OtherHostOnI2p => Self::OtherHostOnI2p,
            SearchFault::HttpsOnI2p => Self::HttpsOnI2p,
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

/// How often each source is searched for cross-seeds, and for what. The same
/// for every source; no setting changes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "CrossSeedSearchTimings")]
pub struct CrossSeedSearchTimingsGql {
    /// Between two requests to one source, whatever they are for.
    pub spacing_seconds: u32,
    /// The most one sweep of a source searches for, torrents and Usenet jobs
    /// together.
    pub sweep_search_count: u32,
    /// Between the starts of two sweeps of a source.
    pub sweep_period_seconds: u32,
    /// How long what was searched for is not searched for again.
    pub search_again_after_days: u32,
    /// How long after its first search it is still searched for.
    pub searched_for_days: u32,
}

impl From<SearchTimings> for CrossSeedSearchTimingsGql {
    fn from(timings: SearchTimings) -> Self {
        Self {
            spacing_seconds: timings.spacing_secs,
            sweep_search_count: timings.sweep_searchees,
            sweep_period_seconds: timings.sweep_every_secs,
            search_again_after_days: timings.search_again_days,
            searched_for_days: timings.searched_for_days,
        }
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
            Err(SearchSourceFault::MayNot(refused)) => return Err(not_on(refused)),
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
            Err(SearchSourceFault::I2pHostOffI2p) => Status::I2pHostOffI2p,
            Err(SearchSourceFault::OtherHostOnI2p) => Status::OtherHostOnI2p,
            Err(SearchSourceFault::HttpsOnI2p) => Status::HttpsOnI2p,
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

// The name of each secret `sources` link in what is shown of them.
fn names_of<'a>(
    db: &Database,
    sources: impl Iterator<Item = &'a SearchSource>,
    parts: &BTreeMap<u32, SearchParts>,
) -> std::result::Result<BTreeMap<SecretId, String>, weaver_server_core::StateError> {
    let ids: BTreeSet<_> = sources
        .map(|source| source.url.as_str())
        .chain(parts.values().flat_map(|parts| {
            let headers = parts.headers.iter().map(|header| header.value.as_str());
            headers.chain(parts.body.as_deref())
        }))
        .flat_map(linked_secrets)
        .collect();
    db.secret_names(&ids.into_iter().collect::<Vec<_>>())
}

// Source `id` as it is stored. None when there is none.
fn read(db: &Database, id: u32) -> Result<Option<CrossSeedSearchSourceGql>> {
    let Some(source) = db.cross_seed_search_source(id).map_err(state_error)? else {
        return Ok(None);
    };
    let parts = db.cross_seed_search_parts(&[id]).map_err(state_error)?;
    let names = names_of(db, std::iter::once(&source), &parts).map_err(state_error)?;
    let parts = parts.into_values().next().unwrap_or_default();
    let state = db.cross_seed_search_source_state(id).map_err(state_error)?;
    Ok(Some(CrossSeedSearchSourceGql::of(
        source, parts, state, &names,
    )))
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
                let names = names_of(&db, sources.iter(), &parts)?;
                Ok::<_, weaver_server_core::StateError>(
                    sources
                        .into_iter()
                        .map(|source| {
                            let state = states.remove(&source.id).unwrap_or_default();
                            let parts = parts.remove(&source.id).unwrap_or_default();
                            CrossSeedSearchSourceGql::of(source, parts, state, &names)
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
    /// `crossSeedSearch` setting is on. One that links a named secret needs a
    /// recent password check. This, every other change to a source and a test of
    /// one are refused while cross-seeding is off (`CROSS_SEEDING_OFF`), and in
    /// a build without it or without search sources (`NOT_IN_BUILD`).
    #[graphql(guard = "AdminGuard")]
    async fn add_cross_seed_search_source(
        &self,
        ctx: &Context<'_>,
        input: CrossSeedSearchSourceInput,
    ) -> Result<CrossSeedSearchSourceGql> {
        save(ctx, None, input).await
    }

    /// Change a search source. One given another request or secret is no
    /// longer snoozed, and its last fault is forgotten. Linking a named secret
    /// it does not link yet, or changing the scheme, host or port of one that
    /// links any, needs a recent password check.
    #[graphql(guard = "AdminGuard")]
    async fn update_cross_seed_search_source(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: CrossSeedSearchSourceInput,
    ) -> Result<CrossSeedSearchSourceGql> {
        save(ctx, Some(id), input).await
    }

    /// Delete a search source, with what was asked of it. The cross-seeds it
    /// found stay.
    #[graphql(guard = "AdminGuard")]
    async fn delete_cross_seed_search_source(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        require_search_sources(ctx).await?;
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
