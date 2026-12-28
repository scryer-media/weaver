// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_net::proxies::Consumer;
use weaver_server_postproc::post_processing::handlers::WebhookId;
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_secrets::{SecretId, SecretRef};

macro_rules! stored_words {
    ($of:ty { $($variant:path => $word:literal),+ $(,)? }) => {
        impl $of {
            pub fn as_str(self) -> &'static str {
                match self { $($variant => $word),+ }
            }

            pub fn from_persisted(word: &str) -> Option<Self> {
                match word { $($word => Some($variant),)+ _ => None }
            }
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Post,
    Put,
    // Sends no body: what it says is in its address.
    Get,
}

stored_words!(Method {
    Method::Post => "post",
    Method::Put => "put",
    Method::Get => "get",
});

// What a body template writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentType {
    Json,
    Form,
    Text,
}

stored_words!(ContentType {
    ContentType::Json => "json",
    ContentType::Form => "form",
    ContentType::Text => "text",
});

impl ContentType {
    pub fn mime(self) -> &'static str {
        match self {
            Self::Json => "application/json",
            Self::Form => "application/x-www-form-urlencoded",
            Self::Text => "text/plain; charset=utf-8",
        }
    }
}

// Whose saved route a webhook leaves on. It has none of its own, and one that
// is down is waited for: no other is taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookRoute {
    // Weaver's own requests'.
    Outbound,
    CrossSeedSearch,
    // One RSS feed's, by its id.
    RssFeed(u32),
}

impl WebhookRoute {
    pub fn consumer(self) -> Consumer {
        match self {
            Self::Outbound => Consumer::Outbound,
            Self::CrossSeedSearch => Consumer::CrossSeedSearch,
            Self::RssFeed(id) => Consumer::Rss(id),
        }
    }

    pub(crate) fn kind(self) -> RouteWord {
        match self {
            Self::Outbound => RouteWord::Outbound,
            Self::CrossSeedSearch => RouteWord::CrossSeedSearch,
            Self::RssFeed(_) => RouteWord::RssFeed,
        }
    }

    pub fn feed(self) -> Option<u32> {
        match self {
            Self::Outbound | Self::CrossSeedSearch => None,
            Self::RssFeed(id) => Some(id),
        }
    }

    pub(crate) fn from_persisted(kind: &str, feed: Option<u32>) -> Option<Self> {
        match (RouteWord::from_persisted(kind)?, feed) {
            (RouteWord::Outbound, None) => Some(Self::Outbound),
            (RouteWord::CrossSeedSearch, None) => Some(Self::CrossSeedSearch),
            (RouteWord::RssFeed, Some(id)) => Some(Self::RssFeed(id)),
            (RouteWord::Outbound | RouteWord::CrossSeedSearch, Some(_))
            | (RouteWord::RssFeed, None) => None,
        }
    }
}

// The kind of a route, as it is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RouteWord {
    Outbound,
    CrossSeedSearch,
    RssFeed,
}

stored_words!(RouteWord {
    RouteWord::Outbound => "outbound",
    RouteWord::CrossSeedSearch => "cross_seed_search",
    RouteWord::RssFeed => "rss_feed",
});

// A secret as it was stored.
#[derive(Clone, PartialEq, Eq)]
pub enum StoredSecret {
    None,
    Open(String),
    // One is stored that the instance key does not open.
    Sealed,
}

impl StoredSecret {
    pub fn is_stored(&self) -> bool {
        match self {
            Self::None => false,
            Self::Open(_) | Self::Sealed => true,
        }
    }
}

// Never the secret itself.
impl std::fmt::Debug for StoredSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "None",
            Self::Open(_) => "Open(..)",
            Self::Sealed => "Sealed",
        })
    }
}

// A password or a signing secret: typed for this webhook, or a named secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Credential {
    Typed(StoredSecret),
    Linked(SecretRef),
}

impl Credential {
    pub fn is_stored(&self) -> bool {
        match self {
            Self::Typed(secret) => secret.is_stored(),
            Self::Linked(_) => true,
        }
    }

    pub fn linked(&self) -> Option<&SecretRef> {
        match self {
            Self::Typed(_) => None,
            Self::Linked(secret) => Some(secret),
        }
    }
}

// The part of a webhook that links a named secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SecretSlot {
    Address,
    Header,
    Body,
    Password,
    Signing,
}

stored_words!(SecretSlot {
    SecretSlot::Address => "address",
    SecretSlot::Header => "header",
    SecretSlot::Body => "body",
    SecretSlot::Password => "password",
    SecretSlot::Signing => "signing",
});

// What an edit makes of a secret.
#[derive(Clone, PartialEq, Eq)]
pub enum SecretEdit {
    Keep,
    Clear,
    Set(String),
    // The named secret takes the place of what was typed.
    Link(SecretId),
}

// Never the secret itself.
impl std::fmt::Debug for SecretEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Keep => "Keep",
            Self::Clear => "Clear",
            Self::Set(_) => "Set(..)",
            Self::Link(_) => "Link(..)",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookHeader {
    pub name: String,
    pub value: StoredSecret,
}

// A webhook as it is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Webhook {
    pub id: WebhookId,
    pub name: String,
    pub enabled: bool,
    pub events: Vec<QueueEvent>,
    pub method: Method,
    // A template. A secret whole: a token may stand anywhere past its host.
    // Here, in a body and in a header's value, `{secret:ID}` links a secret.
    pub address: StoredSecret,
    // The address's scheme, host and port.
    pub destination: String,
    pub route: WebhookRoute,
    pub content_type: ContentType,
    // None sends the default message.
    pub body_template: Option<String>,
    pub headers: Vec<WebhookHeader>,
    pub username: Option<String>,
    pub password: Credential,
    pub signing_secret: Credential,
    // Every named secret it links, each once.
    pub secrets: Vec<SecretRef>,
}

// A header as it is saved.
#[derive(Clone, PartialEq, Eq)]
pub struct HeaderEdit {
    pub name: String,
    // None keeps the value stored under that name.
    pub value: Option<String>,
}

// Never the value itself.
impl std::fmt::Debug for HeaderEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeaderEdit")
            .field("name", &self.name)
            .field("value", &self.value.as_ref().map(|_| ".."))
            .finish()
    }
}

// A webhook as the operator saves it.
#[derive(Clone, PartialEq, Eq)]
pub struct WebhookEdit {
    pub name: String,
    pub enabled: bool,
    pub events: Vec<QueueEvent>,
    pub method: Method,
    pub address: String,
    pub route: WebhookRoute,
    pub content_type: ContentType,
    pub body_template: Option<String>,
    // The whole list, in order.
    pub headers: Vec<HeaderEdit>,
    pub username: Option<String>,
    pub password: SecretEdit,
    pub signing_secret: SecretEdit,
}

// Never the address, nor any secret.
impl std::fmt::Debug for WebhookEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookEdit")
            .field("name", &self.name)
            .field("enabled", &self.enabled)
            .field("events", &self.events)
            .field("route", &self.route)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

// One line of the list of webhooks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookSummary {
    pub id: WebhookId,
    pub name: String,
    pub enabled: bool,
    pub destination: String,
    pub events: Vec<QueueEvent>,
}

// What of a webhook names the operator's own: hidden from diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookIdentity {
    pub id: WebhookId,
    pub name: String,
    pub destination: String,
    pub username: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookName {
    pub id: WebhookId,
    pub name: String,
}
