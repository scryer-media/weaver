// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_json::{Map, Value, json};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::error::Refusal;
use weaver_server_db::persistence::refusal_code::RefusalCode;
pub use weaver_server_db::persistence::refusal_code::WebhookRefusalCode;
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_webhook_message::signature::{MAX_SECRET_BYTES, MIN_SECRET_BYTES};
use weaver_server_webhook_message::{HeaderError, HeadersError, TemplateError};

use crate::bounds::{MAX_NAME_CHARS, MAX_PASSWORD_BYTES, MAX_USERNAME_BYTES, MAX_WEBHOOKS};
use crate::model::SecretSlot;

// Why a webhook was refused. `code` names the condition and is part of the
// API. None carries an address, a header's value or a secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebhookRefusal {
    NotFound,
    LimitReached,
    NameRequired,
    NameLength,
    NoEvents,
    // Weaver never raises it.
    EventNotOffered(QueueEvent),
    RouteUnknown,
    TemplateInvalid(TemplateField, TemplateProblem),
    AddressInvalid,
    HeaderInvalid(HeaderProblem),
    // Basic credentials cannot carry it.
    UsernameInvalid,
    BasicLength(BasicField),
    SecretLength,
    SecretNotBase64,
    // Secrets are not stored under an instance key that no store keeps.
    KeyNotKept,
    // No secret has the id linked there.
    SecretUnknown(SecretSlot),
    // The instance key does not open the secret linked there.
    SecretUnusable(SecretSlot),
}

// A part that links a secret, as a refusal names it.
fn slot_word(slot: SecretSlot) -> &'static str {
    match slot {
        SecretSlot::Address => "ADDRESS",
        SecretSlot::Header => "HEADER",
        SecretSlot::Body => "BODY",
        SecretSlot::Password => "PASSWORD",
        SecretSlot::Signing => "SIGNING_SECRET",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BasicField {
    Username,
    Password,
}

impl BasicField {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Username => "USERNAME",
            Self::Password => "PASSWORD",
        }
    }

    fn limit(self) -> usize {
        match self {
            Self::Username => MAX_USERNAME_BYTES,
            Self::Password => MAX_PASSWORD_BYTES,
        }
    }
}

// The two parts of a webhook that are templates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateField {
    Address,
    Body,
}

impl TemplateField {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Address => "ADDRESS",
            Self::Body => "BODY",
        }
    }
}

macro_rules! codes {
    ($(#[$meta:meta])* pub enum $name:ident { $($variant:ident => $word:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name { $($variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $word),+ }
            }
        }
    };
}

codes! {
    pub enum TemplateProblemCode {
        TooLong => "TOO_LONG",
        TooManyTokens => "TOO_MANY_TOKENS",
        TooManyFilters => "TOO_MANY_FILTERS",
        UnmatchedOpen => "UNMATCHED_OPEN",
        UnmatchedClose => "UNMATCHED_CLOSE",
        EmptyName => "EMPTY_NAME",
        BadPadding => "BAD_PADDING",
        PaddingTooWide => "PADDING_TOO_WIDE",
        UnknownFilter => "UNKNOWN_FILTER",
        BadFilterArgument => "BAD_FILTER_ARGUMENT",
        FilterArgumentTooLarge => "FILTER_ARGUMENT_TOO_LARGE",
        JsonListNotLast => "JSON_LIST_NOT_LAST",
        BadGuard => "BAD_GUARD",
        NestedGroup => "NESTED_GROUP",
        GroupAlternative => "GROUP_ALTERNATIVE",
        UnknownName => "UNKNOWN_NAME",
        PaddingOnList => "PADDING_ON_LIST",
        ListFilterOnText => "LIST_FILTER_ON_TEXT",
        JsonListOutsideJson => "JSON_LIST_OUTSIDE_JSON",
        // `name` is what no secret is called.
        SecretUnknown => "SECRET_UNKNOWN",
        SecretFilter => "SECRET_FILTER",
    }
}

// What is wrong with a template, and where: `offset` is in bytes of its
// UTF-8, none for the template as a whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateProblem {
    pub code: TemplateProblemCode,
    pub offset: Option<usize>,
    pub limit: Option<usize>,
    pub filter: Option<String>,
    pub name: Option<String>,
}

impl TemplateProblem {
    pub(crate) fn of(template: &str, error: TemplateError) -> Self {
        use TemplateProblemCode as Code;
        let problem = |code, offset: usize| Self {
            code,
            offset: Some(offset),
            limit: None,
            filter: None,
            name: None,
        };
        let filtered = |code, offset, filter: weaver_server_webhook_message::FilterName| Self {
            filter: Some(filter.as_str().to_owned()),
            ..problem(code, offset)
        };
        let limited = |limit, at: Self| Self {
            limit: Some(limit),
            ..at
        };
        match error {
            TemplateError::TooLong { limit } => Self {
                offset: None,
                ..limited(limit, problem(Code::TooLong, 0))
            },
            TemplateError::TooManyTokens { offset, limit } => {
                limited(limit, problem(Code::TooManyTokens, offset))
            }
            TemplateError::TooManyFilters { offset, limit } => {
                limited(limit, problem(Code::TooManyFilters, offset))
            }
            TemplateError::UnmatchedOpen { offset } => problem(Code::UnmatchedOpen, offset),
            TemplateError::UnmatchedClose { offset } => problem(Code::UnmatchedClose, offset),
            TemplateError::EmptyName { offset } => problem(Code::EmptyName, offset),
            TemplateError::BadPadding { offset } => problem(Code::BadPadding, offset),
            TemplateError::PaddingTooWide { offset, limit } => {
                limited(limit, problem(Code::PaddingTooWide, offset))
            }
            TemplateError::UnknownFilter { offset } => Self {
                // As it is written, up to its argument or its end.
                filter: template
                    .get(offset..)
                    .and_then(|rest| rest.split([':', '|', '{', '}']).next())
                    .map(|written| written.trim().to_owned()),
                ..problem(Code::UnknownFilter, offset)
            },
            TemplateError::BadFilterArgument { offset, filter } => {
                filtered(Code::BadFilterArgument, offset, filter)
            }
            TemplateError::FilterArgumentTooLarge {
                offset,
                filter,
                limit,
            } => limited(
                limit,
                filtered(Code::FilterArgumentTooLarge, offset, filter),
            ),
            TemplateError::JsonListNotLast { offset } => problem(Code::JsonListNotLast, offset),
            TemplateError::BadGuard { offset } => problem(Code::BadGuard, offset),
            TemplateError::NestedGroup { offset } => problem(Code::NestedGroup, offset),
            TemplateError::GroupAlternative { offset } => problem(Code::GroupAlternative, offset),
            TemplateError::UnknownName { offset, name } => Self {
                name: Some(name),
                ..problem(Code::UnknownName, offset)
            },
            TemplateError::PaddingOnList { offset } => problem(Code::PaddingOnList, offset),
            TemplateError::ListFilterOnText { offset, filter } => {
                filtered(Code::ListFilterOnText, offset, filter)
            }
            TemplateError::JsonListOutsideJson { offset } => {
                problem(Code::JsonListOutsideJson, offset)
            }
            TemplateError::SecretFilter { offset } => problem(Code::SecretFilter, offset),
        }
    }
}

codes! {
    pub enum HeaderReason {
        EmptyName => "EMPTY_NAME",
        NameTooLong => "NAME_TOO_LONG",
        NameLineBreak => "NAME_LINE_BREAK",
        NameNotToken => "NAME_NOT_TOKEN",
        SetBySender => "SET_BY_SENDER",
        ValueTooLong => "VALUE_TOO_LONG",
        ValueLineBreak => "VALUE_LINE_BREAK",
        ValueNotVisibleAscii => "VALUE_NOT_VISIBLE_ASCII",
        Duplicate => "DUPLICATE",
        TooMany => "TOO_MANY",
        ValueMissing => "VALUE_MISSING",
        SecretUnknown => "SECRET_UNKNOWN",
    }
}

// The first header that was refused, by its place in the list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderProblem {
    pub index: usize,
    pub reason: HeaderReason,
    pub limit: Option<usize>,
    // What no secret is called.
    pub name: Option<String>,
}

impl HeaderProblem {
    pub(crate) fn at(index: usize, reason: HeaderReason) -> Self {
        Self {
            index,
            reason,
            limit: None,
            name: None,
        }
    }
}

impl From<HeadersError> for HeaderProblem {
    fn from(HeadersError { index, error }: HeadersError) -> Self {
        let (reason, limit) = match error {
            HeaderError::EmptyName => (HeaderReason::EmptyName, None),
            HeaderError::NameTooLong { limit } => (HeaderReason::NameTooLong, Some(limit)),
            HeaderError::NameLineBreak => (HeaderReason::NameLineBreak, None),
            HeaderError::NameNotToken => (HeaderReason::NameNotToken, None),
            HeaderError::SetBySender => (HeaderReason::SetBySender, None),
            HeaderError::ValueTooLong { limit } => (HeaderReason::ValueTooLong, Some(limit)),
            HeaderError::ValueLineBreak => (HeaderReason::ValueLineBreak, None),
            HeaderError::ValueNotVisibleAscii => (HeaderReason::ValueNotVisibleAscii, None),
            HeaderError::Duplicate => (HeaderReason::Duplicate, None),
            HeaderError::TooMany { limit } => (HeaderReason::TooMany, Some(limit)),
        };
        Self {
            index,
            reason,
            limit,
            name: None,
        }
    }
}

impl WebhookRefusal {
    pub fn code(&self) -> WebhookRefusalCode {
        match self {
            Self::NotFound => WebhookRefusalCode::NotFound,
            Self::LimitReached => WebhookRefusalCode::LimitReached,
            Self::NameRequired => WebhookRefusalCode::NameRequired,
            Self::NameLength => WebhookRefusalCode::NameLength,
            Self::NoEvents => WebhookRefusalCode::NoEvents,
            Self::EventNotOffered(_) => WebhookRefusalCode::EventNotOffered,
            Self::RouteUnknown => WebhookRefusalCode::RouteUnknown,
            Self::TemplateInvalid(..) => WebhookRefusalCode::TemplateInvalid,
            Self::AddressInvalid => WebhookRefusalCode::AddressInvalid,
            Self::HeaderInvalid(_) => WebhookRefusalCode::HeaderInvalid,
            Self::UsernameInvalid => WebhookRefusalCode::UsernameInvalid,
            Self::BasicLength(_) => WebhookRefusalCode::BasicLength,
            Self::SecretLength => WebhookRefusalCode::SecretLength,
            Self::SecretNotBase64 => WebhookRefusalCode::SecretNotBase64,
            Self::KeyNotKept => WebhookRefusalCode::KeyNotKept,
            Self::SecretUnknown(_) => WebhookRefusalCode::SecretUnknown,
            Self::SecretUnusable(_) => WebhookRefusalCode::SecretUnusable,
        }
    }

    pub fn params(&self) -> Map {
        let params = match self {
            Self::NotFound
            | Self::NameRequired
            | Self::NoEvents
            | Self::RouteUnknown
            | Self::AddressInvalid
            | Self::UsernameInvalid
            | Self::SecretNotBase64
            | Self::KeyNotKept => Value::Null,
            Self::LimitReached => json!({ "limit": MAX_WEBHOOKS }),
            Self::NameLength => json!({ "limit": MAX_NAME_CHARS }),
            Self::EventNotOffered(event) => json!({ "event": event.as_str() }),
            Self::TemplateInvalid(field, problem) => json!({
                "field": field.as_str(),
                "code": problem.code.as_str(),
                "offset": problem.offset,
                "limit": problem.limit,
                "filter": problem.filter,
                "name": problem.name,
            }),
            Self::HeaderInvalid(problem) => json!({
                "index": problem.index,
                "reason": problem.reason.as_str(),
                "limit": problem.limit,
                "name": problem.name,
            }),
            Self::SecretUnknown(slot) | Self::SecretUnusable(slot) => {
                json!({ "field": slot_word(*slot) })
            }
            Self::BasicLength(field) => {
                json!({ "field": field.as_str(), "limit": field.limit() })
            }
            Self::SecretLength => {
                json!({ "minimum": MIN_SECRET_BYTES, "maximum": MAX_SECRET_BYTES })
            }
        };
        match params {
            Value::Object(params) => params,
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Array(_) => Map::new(),
        }
    }
}

impl std::fmt::Display for WebhookRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sentence = match self {
            Self::NotFound => "This webhook no longer exists.",
            Self::LimitReached => return write!(f, "At most {MAX_WEBHOOKS} webhooks are kept."),
            Self::NameRequired => "Enter a name.",
            Self::NameLength => {
                return write!(f, "A name has at most {MAX_NAME_CHARS} characters.");
            }
            Self::NoEvents => "Choose at least one event.",
            Self::EventNotOffered(event) => {
                return write!(f, "{} is never raised.", event.as_str());
            }
            Self::RouteUnknown => "This route no longer exists.",
            Self::TemplateInvalid(..) => "The template is not valid.",
            Self::AddressInvalid => "Enter a valid HTTP or HTTPS address.",
            Self::HeaderInvalid(_) => "A header is not valid.",
            Self::UsernameInvalid => "A user name cannot hold a colon or a control character.",
            Self::BasicLength(BasicField::Username) => {
                return write!(f, "A user name has at most {MAX_USERNAME_BYTES} bytes.");
            }
            Self::BasicLength(BasicField::Password) => {
                return write!(f, "A password has at most {MAX_PASSWORD_BYTES} bytes.");
            }
            Self::SecretLength => {
                return write!(
                    f,
                    "The signing secret needs {MIN_SECRET_BYTES} to {MAX_SECRET_BYTES} bytes."
                );
            }
            Self::SecretNotBase64 => {
                "A signing secret is written in base64, with or without whsec_ ahead of it."
            }
            Self::KeyNotKept => {
                "Webhooks are not stored while the encryption key is held in memory only. Configure a key store or set WEAVER_ENCRYPTION_KEY."
            }
            Self::SecretUnknown(_) => "This secret no longer exists.",
            Self::SecretUnusable(_) => "This secret cannot be read. Give it its value again.",
        };
        f.write_str(sentence)
    }
}

impl From<&WebhookRefusal> for Refusal {
    fn from(refusal: &WebhookRefusal) -> Self {
        Self {
            code: RefusalCode::Webhook(refusal.code()),
            reason: None,
            message: refusal.to_string(),
            params: refusal.params(),
        }
    }
}

impl From<WebhookRefusal> for StateError {
    fn from(refusal: WebhookRefusal) -> Self {
        Self::Refused(Refusal::from(&refusal))
    }
}
