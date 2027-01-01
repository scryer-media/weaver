// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The webhooks an operator saved. A stored header value, password or signing
// secret is in no answer, and an address is whole only where one webhook is
// opened for editing.

use std::sync::Arc;

use graphql_turbo::{Context, Enum, InputObject, MaybeUndefined, Object, Result, SimpleObject};
use weaver_server_core::secrets::SecretId;
use weaver_server_core::webhooks::{
    ContentType, DeliveryCause, DeliveryOutcome, DeliveryState, FactKind, HeaderEdit,
    LoggedDelivery, Method, Preview, QueueEvent, Saved, SecretEdit, StoredSecret, TemplateField,
    TemplateProblem, TemplateProblemCode, TestResult, Webhook, WebhookEdit, WebhookId,
    WebhookRefusal, WebhookRoute, WebhookSummary, fact_names, new_signing_secret,
};
use weaver_server_core::{Database, StateError};

use weaver_server_api_core::auth::{AdminGuard, internal_error, require_fresh_admin};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_types::post_processing::types::{QueueEventGql, SecretRefGql};

pub type WebhookService = weaver_server_core::webhooks::WebhookService<Database>;

// The most rows one page holds.
const PAGE_MAX: u32 = 100;

fn service(ctx: &Context<'_>) -> Result<Arc<WebhookService>> {
    ctx.data::<Arc<WebhookService>>().cloned()
}

async fn blocking<T: Send + 'static>(
    ctx: &Context<'_>,
    task: impl FnOnce(&WebhookService) -> std::result::Result<T, StateError> + Send + 'static,
) -> Result<T> {
    let service = service(ctx)?;
    spawn_blocking_with(move || task(&service), state_error).await
}

// One enum of the API and the one it stands for, each way.
macro_rules! mirrored {
    ($api:ident, $core:ident { $($variant:ident => $of:ident),+ $(,)? }) => {
        impl From<$core> for $api {
            fn from(value: $core) -> Self {
                match value { $($core::$of => Self::$variant),+ }
            }
        }

        impl From<$api> for $core {
            fn from(value: $api) -> Self {
                match value { $($api::$variant => Self::$of),+ }
            }
        }
    };
}

/// How a webhook's request is made. A GET sends no body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookMethod")]
pub enum WebhookMethodGql {
    Post,
    Put,
    Get,
}

mirrored!(WebhookMethodGql, Method { Post => Post, Put => Put, Get => Get });

/// What a webhook's body template writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookContentType")]
pub enum WebhookContentTypeGql {
    Json,
    Form,
    Text,
}

mirrored!(WebhookContentTypeGql, ContentType { Json => Json, Form => Form, Text => Text });

/// The saved route a webhook is sent on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookRouteKind")]
pub enum WebhookRouteKindGql {
    /// The one Weaver's own requests take.
    Outbound,
    /// The one searches for cross-seeds take.
    CrossSeedSearch,
    /// One RSS feed's.
    RssFeed,
}

/// The saved route a webhook is sent on. While it is down nothing is sent,
/// and no other route is taken.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "WebhookRoute")]
pub struct WebhookRouteGql {
    pub kind: WebhookRouteKindGql,
    /// The feed, for the route of one.
    pub feed_id: Option<u32>,
}

impl From<WebhookRoute> for WebhookRouteGql {
    fn from(route: WebhookRoute) -> Self {
        Self {
            kind: match route {
                WebhookRoute::Outbound => WebhookRouteKindGql::Outbound,
                WebhookRoute::CrossSeedSearch => WebhookRouteKindGql::CrossSeedSearch,
                WebhookRoute::RssFeed(_) => WebhookRouteKindGql::RssFeed,
            },
            feed_id: route.feed(),
        }
    }
}

/// The saved route a webhook is to be sent on.
#[derive(Clone, Copy, Debug, InputObject)]
#[graphql(name = "WebhookRouteInput")]
pub struct WebhookRouteInputGql {
    pub kind: WebhookRouteKindGql,
    /// The feed, for the route of one.
    pub feed_id: Option<u32>,
}

impl WebhookRouteInputGql {
    fn route(self) -> std::result::Result<WebhookRoute, StateError> {
        match (self.kind, self.feed_id) {
            (WebhookRouteKindGql::Outbound, None) => Ok(WebhookRoute::Outbound),
            (WebhookRouteKindGql::CrossSeedSearch, None) => Ok(WebhookRoute::CrossSeedSearch),
            (WebhookRouteKindGql::RssFeed, Some(id)) => Ok(WebhookRoute::RssFeed(id)),
            (WebhookRouteKindGql::Outbound | WebhookRouteKindGql::CrossSeedSearch, Some(_))
            | (WebhookRouteKindGql::RssFeed, None) => Err(WebhookRefusal::RouteUnknown.into()),
        }
    }
}

/// A route a webhook may be sent on.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookRouteChoice")]
pub struct WebhookRouteChoiceGql {
    pub kind: WebhookRouteKindGql,
    pub feed_id: Option<u32>,
    /// The feed's name, for the route of one.
    pub feed_name: Option<String>,
}

/// Where a delivery stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookOutcome")]
pub enum WebhookOutcomeGql {
    /// Not sent yet.
    Waiting,
    /// Its route could not carry it; it is sent once the route can.
    WaitingForRoute,
    /// A try failed and another is due.
    Retrying,
    Delivered,
    Failed,
    /// Too much was owed to the webhook already, so it was not sent.
    Dropped,
}

impl From<DeliveryState> for WebhookOutcomeGql {
    fn from(state: DeliveryState) -> Self {
        match state {
            DeliveryState::Waiting => Self::Waiting,
            DeliveryState::WaitingForRoute => Self::WaitingForRoute,
            DeliveryState::Retrying => Self::Retrying,
            DeliveryState::Ended(DeliveryOutcome::Delivered) => Self::Delivered,
            DeliveryState::Ended(DeliveryOutcome::Failed) => Self::Failed,
            DeliveryState::Ended(DeliveryOutcome::Dropped) => Self::Dropped,
        }
    }
}

/// Why a webhook was not delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookFailure")]
pub enum WebhookFailureGql {
    /// The receiver answered with a status other than a 2xx.
    HttpStatus,
    /// The webhook's route is closed or down.
    NoRoute,
    /// The routes are being changed.
    RoutesChanging,
    NameUnresolved,
    /// The address is not one Weaver may ask.
    AddressRefused,
    TlsFailed,
    TimedOut,
    ConnectionFailed,
    /// The address, with the event's facts in it, is not one.
    BadAddress,
    /// The address is an I2P host, and the route does not end at an I2P proxy.
    #[graphql(name = "I2P_HOST_OFF_I2P")]
    I2pHostOffI2p,
    /// The route ends at an I2P proxy, and the address is no I2P host.
    #[graphql(name = "OTHER_HOST_ON_I2P")]
    OtherHostOnI2p,
    /// The address is an I2P host asked over https.
    #[graphql(name = "HTTPS_ON_I2P")]
    HttpsOnI2p,
    /// The address or the body, with the event's facts in it, is too long.
    MessageTooLong,
    /// A stored secret does not open with this instance's key.
    SecretSealed,
    /// A linked secret holds what cannot stand where it is linked: a header's
    /// value, or the signing secret.
    SecretUnusable,
    /// Too much was owed to the webhook already.
    QueueFull,
    /// It was owed for longer than a delivery is kept trying.
    Expired,
    /// The message could not be written.
    Internal,
}

mirrored!(WebhookFailureGql, DeliveryCause {
    HttpStatus => HttpStatus,
    NoRoute => NoRoute,
    RoutesChanging => RoutesChanging,
    NameUnresolved => NameUnresolved,
    AddressRefused => AddressRefused,
    TlsFailed => Tls,
    TimedOut => TimedOut,
    ConnectionFailed => Connection,
    BadAddress => BadAddress,
    I2pHostOffI2p => I2pHostOffI2p,
    OtherHostOnI2p => OtherHostOnI2p,
    HttpsOnI2p => HttpsOnI2p,
    MessageTooLong => MessageTooLong,
    SecretSealed => SecretUnreadable,
    SecretUnusable => SecretUnusable,
    QueueFull => QueueFull,
    Expired => Expired,
    Internal => Internal,
});

/// What a webhook was last sent, and how that went.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "WebhookLastDelivery")]
pub struct WebhookLastDeliveryGql {
    pub outcome: WebhookOutcomeGql,
    pub http_status: Option<u16>,
    /// In milliseconds since 1970.
    pub at: i64,
}

impl From<&LoggedDelivery> for WebhookLastDeliveryGql {
    fn from(delivery: &LoggedDelivery) -> Self {
        Self {
            outcome: delivery.state.into(),
            http_status: delivery.status_code,
            at: delivery.at_epoch_ms,
        }
    }
}

/// A webhook, as a list shows it.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookRow")]
pub struct WebhookRowGql {
    pub id: i64,
    pub name: String,
    pub enabled: bool,
    /// The scheme, host and port it is sent to.
    pub destination: String,
    pub events: Vec<QueueEventGql>,
    /// Null for one that was sent nothing yet.
    pub last_delivery: Option<WebhookLastDeliveryGql>,
}

impl WebhookRowGql {
    fn of(webhook: WebhookSummary, last: Option<&LoggedDelivery>) -> Self {
        Self {
            id: webhook.id.0,
            name: webhook.name,
            enabled: webhook.enabled,
            destination: webhook.destination,
            events: webhook.events.into_iter().map(Into::into).collect(),
            last_delivery: last.map(Into::into),
        }
    }
}

// `webhooks` as a list shows them; how each last went is read only when it
// is `asked` for, for all of them at once.
fn rows(
    service: &WebhookService,
    webhooks: Vec<WebhookSummary>,
    asked: bool,
) -> std::result::Result<Vec<WebhookRowGql>, StateError> {
    let last = if asked {
        let ids: Vec<_> = webhooks.iter().map(|webhook| webhook.id).collect();
        service.last_deliveries(&ids)?
    } else {
        Default::default()
    };
    Ok(webhooks
        .into_iter()
        .map(|webhook| {
            let last = last.get(&webhook.id);
            WebhookRowGql::of(webhook, last)
        })
        .collect())
}

fn row(
    service: &WebhookService,
    id: WebhookId,
    asked: bool,
) -> std::result::Result<WebhookRowGql, StateError> {
    rows(service, vec![service.summary(id)?], asked)?
        .pop()
        .ok_or_else(|| WebhookRefusal::NotFound.into())
}

/// A page of webhooks, in the order they were added.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookPage")]
pub struct WebhookPageGql {
    pub webhooks: Vec<WebhookRowGql>,
    /// What to pass as `after` for the next page; null on the last.
    pub next_after: Option<i64>,
}

/// A header a webhook adds.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookHeader")]
pub struct WebhookHeaderGql {
    pub name: String,
    pub has_value: bool,
}

/// A webhook, as it is edited.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "Webhook")]
pub struct WebhookGql {
    pub id: i64,
    pub name: String,
    pub enabled: bool,
    pub events: Vec<QueueEventGql>,
    pub method: WebhookMethodGql,
    /// Where it is sent: a template, with each secret it links as
    /// `{secret:NAME}`. Null when what is stored does not open
    /// with this instance's key.
    pub address: Option<String>,
    pub route: WebhookRouteGql,
    /// What the body template writes. The default message is JSON.
    pub content_type: WebhookContentTypeGql,
    /// Each secret it links stands as `{secret:NAME}`. Null sends the default
    /// message.
    pub body_template: Option<String>,
    pub headers: Vec<WebhookHeaderGql>,
    /// The HTTP Basic user name.
    pub username: Option<String>,
    /// Whether it has a password, typed or linked.
    pub has_password: bool,
    /// The named secret that is its password; null for a typed one.
    pub password_secret: Option<SecretRefGql>,
    /// Whether each message is signed.
    pub has_signing_secret: bool,
    /// The named secret each message is signed with; null for a typed one.
    pub signing_secret: Option<SecretRefGql>,
}

impl From<Webhook> for WebhookGql {
    fn from(webhook: Webhook) -> Self {
        Self {
            id: webhook.id.0,
            name: webhook.name,
            enabled: webhook.enabled,
            events: webhook.events.into_iter().map(Into::into).collect(),
            method: webhook.method.into(),
            address: match webhook.address {
                StoredSecret::Open(address) => Some(address),
                StoredSecret::Sealed | StoredSecret::None => None,
            },
            route: webhook.route.into(),
            content_type: webhook.content_type.into(),
            body_template: webhook.body_template,
            headers: webhook
                .headers
                .into_iter()
                .map(|header| WebhookHeaderGql {
                    has_value: header.value.is_stored(),
                    name: header.name,
                })
                .collect(),
            username: webhook.username,
            has_password: webhook.password.is_stored(),
            password_secret: webhook.password.linked().cloned().map(Into::into),
            has_signing_secret: webhook.signing_secret.is_stored(),
            signing_secret: webhook.signing_secret.linked().cloned().map(Into::into),
        }
    }
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookName")]
pub struct WebhookNameGql {
    pub id: i64,
    pub name: String,
}

/// One event a webhook is owed or was sent.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "WebhookDelivery")]
pub struct WebhookDeliveryGql {
    /// Changes once when the delivery ends.
    pub id: i64,
    /// When it was raised, and once it ended when that was, in milliseconds
    /// since 1970.
    pub at: i64,
    pub event: QueueEventGql,
    pub outcome: WebhookOutcomeGql,
    pub cause: Option<WebhookFailureGql>,
    pub http_status: Option<u16>,
    pub attempts: u32,
    /// How long the last try took; null where nothing was tried.
    pub duration_ms: Option<u64>,
}

impl From<LoggedDelivery> for WebhookDeliveryGql {
    fn from(delivery: LoggedDelivery) -> Self {
        Self {
            id: delivery.seq,
            at: delivery.at_epoch_ms,
            event: delivery.event.into(),
            outcome: delivery.state.into(),
            cause: delivery.cause.map(Into::into),
            http_status: delivery.status_code,
            attempts: delivery.attempts,
            duration_ms: delivery.duration_ms,
        }
    }
}

/// A page of what a webhook is owed and was sent, latest first.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookDeliveryPage")]
pub struct WebhookDeliveryPageGql {
    pub deliveries: Vec<WebhookDeliveryGql>,
    /// What to pass as `before` for the next page; null on the last.
    pub next_before: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookFactKind")]
pub enum WebhookFactKindGql {
    Text,
    List,
}

mirrored!(WebhookFactKindGql, FactKind { Text => Text, List => List });

/// Something an event says, by the name a template asks for it with.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "WebhookFact")]
pub struct WebhookFactGql {
    pub name: &'static str,
    pub kind: WebhookFactKindGql,
}

/// An event a webhook may be sent for, and what it says.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookEventFacts")]
pub struct WebhookEventFactsGql {
    pub event: QueueEventGql,
    pub facts: Vec<WebhookFactGql>,
}

/// The two parts of a webhook that are templates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookTemplateField")]
pub enum WebhookTemplateFieldGql {
    Address,
    Body,
}

mirrored!(WebhookTemplateFieldGql, TemplateField { Address => Address, Body => Body });

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookTemplateProblemCode")]
pub enum WebhookTemplateProblemCodeGql {
    TooLong,
    TooManyTokens,
    TooManyFilters,
    UnmatchedOpen,
    UnmatchedClose,
    EmptyName,
    BadPadding,
    PaddingTooWide,
    UnknownFilter,
    BadFilterArgument,
    FilterArgumentTooLarge,
    JsonListNotLast,
    BadGuard,
    NestedGroup,
    GroupAlternative,
    UnknownName,
    PaddingOnList,
    ListFilterOnText,
    JsonListOutsideJson,
    /// No secret is called `name`.
    SecretUnknown,
    /// A secret takes no filter.
    SecretFilter,
}

mirrored!(WebhookTemplateProblemCodeGql, TemplateProblemCode {
    TooLong => TooLong,
    TooManyTokens => TooManyTokens,
    TooManyFilters => TooManyFilters,
    UnmatchedOpen => UnmatchedOpen,
    UnmatchedClose => UnmatchedClose,
    EmptyName => EmptyName,
    BadPadding => BadPadding,
    PaddingTooWide => PaddingTooWide,
    UnknownFilter => UnknownFilter,
    BadFilterArgument => BadFilterArgument,
    FilterArgumentTooLarge => FilterArgumentTooLarge,
    JsonListNotLast => JsonListNotLast,
    BadGuard => BadGuard,
    NestedGroup => NestedGroup,
    GroupAlternative => GroupAlternative,
    UnknownName => UnknownName,
    PaddingOnList => PaddingOnList,
    ListFilterOnText => ListFilterOnText,
    JsonListOutsideJson => JsonListOutsideJson,
    SecretUnknown => SecretUnknown,
    SecretFilter => SecretFilter,
});

/// What is wrong with a template.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookTemplateProblem")]
pub struct WebhookTemplateProblemGql {
    pub code: WebhookTemplateProblemCodeGql,
    /// Where, in bytes of its UTF-8; null for the template as a whole.
    pub offset: Option<usize>,
    pub limit: Option<usize>,
    pub filter: Option<String>,
    pub name: Option<String>,
}

impl From<TemplateProblem> for WebhookTemplateProblemGql {
    fn from(problem: TemplateProblem) -> Self {
        Self {
            code: problem.code.into(),
            offset: problem.offset,
            limit: problem.limit,
            filter: problem.filter,
            name: problem.name,
        }
    }
}

/// A template with an event's sample in it, or what is wrong with it: one
/// of the two.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "WebhookPreview")]
pub struct WebhookPreviewGql {
    pub text: Option<String>,
    pub problem: Option<WebhookTemplateProblemGql>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "WebhookTestOutcome")]
pub enum WebhookTestOutcomeGql {
    Delivered,
    Failed,
}

/// How a test went.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "WebhookTestResult")]
pub struct WebhookTestResultGql {
    pub outcome: WebhookTestOutcomeGql,
    /// Null when it was delivered.
    pub cause: Option<WebhookFailureGql>,
    pub http_status: Option<u16>,
    pub duration_ms: u64,
}

impl From<TestResult> for WebhookTestResultGql {
    fn from(result: TestResult) -> Self {
        Self {
            outcome: match result.cause {
                None => WebhookTestOutcomeGql::Delivered,
                Some(_) => WebhookTestOutcomeGql::Failed,
            },
            cause: result.cause.map(Into::into),
            http_status: result.status_code,
            duration_ms: result.duration_ms,
        }
    }
}

/// A header a webhook is to add.
#[derive(InputObject)]
#[graphql(name = "WebhookHeaderInput")]
pub struct WebhookHeaderInputGql {
    pub name: String,
    /// Not blank. `{secret:NAME}` stands for the value of that secret, and
    /// all else is sent as it is. Left out, the value stored under that name is kept.
    pub value: Option<String>,
}

/// A webhook as it is saved.
#[derive(InputObject)]
#[graphql(name = "WebhookInput")]
pub struct WebhookInputGql {
    pub name: String,
    pub enabled: bool,
    pub events: Vec<QueueEventGql>,
    pub method: WebhookMethodGql,
    /// An http or https address: a template past its host and port, where
    /// `{secret:NAME}` stands for the value of that secret.
    pub address: String,
    pub route: WebhookRouteInputGql,
    /// What the body template writes. The default message is JSON.
    pub content_type: WebhookContentTypeGql,
    /// A template, where `{secret:NAME}` stands for the value of that secret.
    /// Null sends the default message.
    pub body_template: Option<String>,
    /// All of them: a stored one that is not here is removed.
    #[graphql(default)]
    pub headers: Vec<WebhookHeaderInputGql>,
    /// The HTTP Basic user name.
    pub username: Option<String>,
    /// The HTTP Basic password. Left out, the stored one is kept; null
    /// removes it.
    pub password: MaybeUndefined<String>,
    /// The id of the named secret that is the password, in place of a typed
    /// one. Left out or null, `password` says what becomes of it.
    pub password_secret_id: Option<String>,
    /// What each message is signed with, by the Standard Webhooks
    /// convention: a key of 16 to 512 bytes in base64, padded or not, with
    /// or without `whsec_` ahead of it. Left out, the stored one is kept;
    /// null removes it.
    pub signing_secret: MaybeUndefined<String>,
    /// The id of the named secret each message is signed with, in place of a
    /// typed one. Left out or null, `signingSecret` says what becomes of it.
    pub signing_secret_id: Option<String>,
}

fn secret(input: MaybeUndefined<String>, link: Option<String>) -> SecretEdit {
    if let Some(id) = link {
        return SecretEdit::Link(SecretId::new(id));
    }
    match input {
        MaybeUndefined::Undefined => SecretEdit::Keep,
        MaybeUndefined::Null => SecretEdit::Clear,
        MaybeUndefined::Value(secret) => SecretEdit::Set(secret),
    }
}

impl WebhookInputGql {
    fn edit(self) -> std::result::Result<WebhookEdit, StateError> {
        Ok(WebhookEdit {
            route: self.route.route()?,
            name: self.name,
            enabled: self.enabled,
            events: self.events.into_iter().map(Into::into).collect(),
            method: self.method.into(),
            address: self.address,
            content_type: self.content_type.into(),
            body_template: self.body_template,
            headers: self
                .headers
                .into_iter()
                .map(|header| HeaderEdit {
                    name: header.name,
                    value: header.value,
                })
                .collect(),
            username: self.username,
            password: secret(self.password, self.password_secret_id),
            signing_secret: secret(self.signing_secret, self.signing_secret_id),
        })
    }
}

weaver_server_api_core::selected_field::selected_fields! {
    WebhookPageField of "WebhookPage" {
        Webhooks => "webhooks",
    }
}

weaver_server_api_core::selected_field::selected_fields! {
    WebhookRowField of "WebhookRow" {
        LastDelivery => "lastDelivery",
    }
}

#[derive(Default)]
pub struct WebhooksQuery;

#[Object]
impl WebhooksQuery {
    /// The webhooks, in the order they were added; at most 100 a page.
    #[graphql(guard = "AdminGuard")]
    async fn webhooks(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = 50)] limit: u32,
        after: Option<i64>,
    ) -> Result<WebhookPageGql> {
        let limit = limit.clamp(1, PAGE_MAX);
        let asked = WebhookRowField::LastDelivery
            .asked(&WebhookPageField::Webhooks.within(&ctx.look_ahead()));
        blocking(ctx, move |service| {
            let mut webhooks = service.list(after, limit + 1)?;
            let more = webhooks.len() > limit as usize;
            webhooks.truncate(limit as usize);
            Ok(WebhookPageGql {
                next_after: webhooks.last().filter(|_| more).map(|last| last.id.0),
                webhooks: rows(service, webhooks, asked)?,
            })
        })
        .await
    }

    /// One webhook, as it is edited; null when it is gone.
    #[graphql(guard = "AdminGuard")]
    async fn webhook(&self, ctx: &Context<'_>, id: i64) -> Result<Option<WebhookGql>> {
        blocking(ctx, move |service| {
            Ok(service.webhook(WebhookId(id))?.map(Into::into))
        })
        .await
    }

    /// The name of every webhook: at most 100.
    #[graphql(guard = "AdminGuard")]
    async fn webhook_names(&self, ctx: &Context<'_>) -> Result<Vec<WebhookNameGql>> {
        blocking(ctx, |service| {
            Ok(service
                .names()?
                .into_iter()
                .map(|webhook| WebhookNameGql {
                    id: webhook.id.0,
                    name: webhook.name,
                })
                .collect())
        })
        .await
    }

    /// What a webhook is owed and was sent, latest first; at most 100 a
    /// page. The latest 200 that ended are kept.
    #[graphql(guard = "AdminGuard")]
    async fn webhook_deliveries(
        &self,
        ctx: &Context<'_>,
        webhook_id: i64,
        #[graphql(default = 25)] limit: u32,
        before: Option<i64>,
    ) -> Result<WebhookDeliveryPageGql> {
        let limit = limit.clamp(1, PAGE_MAX);
        blocking(ctx, move |service| {
            let mut deliveries = service.deliveries(WebhookId(webhook_id), before, limit + 1)?;
            let more = deliveries.len() > limit as usize;
            deliveries.truncate(limit as usize);
            Ok(WebhookDeliveryPageGql {
                next_before: deliveries.last().filter(|_| more).map(|last| last.seq),
                deliveries: deliveries.into_iter().map(Into::into).collect(),
            })
        })
        .await
    }

    /// The events a webhook may be sent for, and what each says.
    #[graphql(guard = "AdminGuard")]
    async fn webhook_event_facts(&self) -> Vec<WebhookEventFactsGql> {
        WebhookService::events()
            .map(|event| WebhookEventFactsGql {
                event: event.into(),
                facts: fact_names(event)
                    .into_iter()
                    .map(|(name, kind)| WebhookFactGql {
                        name,
                        kind: kind.into(),
                    })
                    .collect(),
            })
            .collect()
    }

    /// The saved routes a webhook may be sent on. A build without RSS feeds
    /// offers no feed's, and one without search sources not the search's; a
    /// webhook that has one keeps it.
    #[graphql(guard = "AdminGuard")]
    async fn webhook_routes(&self, ctx: &Context<'_>) -> Result<Vec<WebhookRouteChoiceGql>> {
        let db = ctx.data::<Database>()?;
        let (rss_feeds, search_sources) = (db.rss_feeds(), db.search_sources());
        blocking(ctx, move |service| {
            Ok(service
                .routes()?
                .into_iter()
                .filter(|choice| match choice.route {
                    WebhookRoute::Outbound => true,
                    WebhookRoute::CrossSeedSearch => search_sources.required().is_ok(),
                    WebhookRoute::RssFeed(_) => rss_feeds.required().is_ok(),
                })
                .map(|choice| {
                    let WebhookRouteGql { kind, feed_id } = choice.route.into();
                    WebhookRouteChoiceGql {
                        kind,
                        feed_id,
                        feed_name: choice.feed_name,
                    }
                })
                .collect())
        })
        .await
    }

    /// Fill a template from an event's sample, the one a test sends. A fact
    /// none of `events` has is unknown. A secret stands as `{secret:NAME}`,
    /// never as its value.
    #[graphql(guard = "AdminGuard")]
    async fn preview_webhook_template(
        &self,
        ctx: &Context<'_>,
        field: WebhookTemplateFieldGql,
        template: String,
        content_type: WebhookContentTypeGql,
        events: Vec<QueueEventGql>,
        sample: QueueEventGql,
    ) -> Result<WebhookPreviewGql> {
        let preview = Preview {
            field: field.into(),
            template,
            content_type: content_type.into(),
            events: events.into_iter().map(QueueEvent::from).collect(),
            sample: sample.into(),
        };
        let filled = blocking(ctx, move |service| service.preview(&preview)).await?;
        Ok(match filled {
            Ok(text) => WebhookPreviewGql {
                text: Some(text),
                problem: None,
            },
            Err(problem) => WebhookPreviewGql {
                text: None,
                problem: Some(problem.into()),
            },
        })
    }

    /// A fresh `signingSecret`: `whsec_` and 32 bytes from the system's
    /// randomness in base64. Nothing is kept.
    #[graphql(guard = "AdminGuard")]
    async fn new_webhook_secret(&self) -> Result<String> {
        new_signing_secret().map_err(state_error)
    }
}

// Save `input` as a new webhook, or over the one of `id`. Where a linked
// secret is sent is changed only by who may change secrets.
async fn save(
    ctx: &Context<'_>,
    id: Option<WebhookId>,
    input: WebhookInputGql,
    asked: bool,
) -> Result<WebhookRowGql> {
    let prepared = blocking(ctx, move |service| service.prepare(id, input.edit()?)).await?;
    if prepared.needs_fresh_admin() {
        require_fresh_admin(ctx).await?;
    }
    let saved = match blocking(ctx, move |service| service.save(prepared)).await? {
        Saved::NeedsFreshAdmin(prepared) => {
            require_fresh_admin(ctx).await?;
            blocking(ctx, move |service| service.save(*prepared)).await?
        }
        saved @ Saved::Saved(_) => saved,
    };
    match saved {
        Saved::Saved(id) => blocking(ctx, move |service| row(service, id, asked)).await,
        // What needed the check had it: nothing is asked for twice.
        Saved::NeedsFreshAdmin(_) => Err(internal_error("webhook was not saved")),
    }
}

#[derive(Default)]
pub struct WebhooksMutation;

#[Object]
impl WebhooksMutation {
    /// Add a webhook: at most 100 are kept. One that links a secret needs a
    /// recent password check.
    #[graphql(guard = "AdminGuard")]
    async fn add_webhook(
        &self,
        ctx: &Context<'_>,
        input: WebhookInputGql,
    ) -> Result<WebhookRowGql> {
        save(ctx, None, input, false).await
    }

    /// Save a webhook. What it is still owed is sent as it now is, and
    /// dropped when it is turned off. Linking a secret it does not link yet,
    /// or changing the scheme, host or port of one that links any, needs a
    /// recent password check.
    #[graphql(guard = "AdminGuard")]
    async fn update_webhook(
        &self,
        ctx: &Context<'_>,
        id: i64,
        input: WebhookInputGql,
    ) -> Result<WebhookRowGql> {
        let asked = WebhookRowField::LastDelivery.asked(&ctx.look_ahead());
        save(ctx, Some(WebhookId(id)), input, asked).await
    }

    /// Turn a webhook on or off. One that is turned off is no longer owed
    /// what it was not sent yet.
    #[graphql(guard = "AdminGuard")]
    async fn set_webhook_enabled(
        &self,
        ctx: &Context<'_>,
        id: i64,
        enabled: bool,
    ) -> Result<WebhookRowGql> {
        let asked = WebhookRowField::LastDelivery.asked(&ctx.look_ahead());
        blocking(ctx, move |service| {
            service.set_enabled(WebhookId(id), enabled)?;
            row(service, WebhookId(id), asked)
        })
        .await
    }

    /// Remove a webhook, with what it is owed and the record of what it was
    /// sent.
    #[graphql(guard = "AdminGuard")]
    async fn remove_webhook(&self, ctx: &Context<'_>, id: i64) -> Result<bool> {
        blocking(ctx, move |service| {
            service.remove(WebhookId(id))?;
            Ok(true)
        })
        .await
    }

    /// Send a webhook a sample of `event` now, whether or not it is on, and
    /// say how that went. It is tried once and not recorded.
    #[graphql(guard = "AdminGuard")]
    async fn test_webhook(
        &self,
        ctx: &Context<'_>,
        id: i64,
        event: QueueEventGql,
    ) -> Result<WebhookTestResultGql> {
        service(ctx)?
            .test(WebhookId(id), event.into())
            .await
            .map(Into::into)
            .map_err(state_error)
    }
}
