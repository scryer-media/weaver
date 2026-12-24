// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a webhook is checked for as it is saved, and what its templates are
// read against.

use weaver_server_postproc::post_processing::facts::{self, fact_names, origin};
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_webhook_message::{
    Escape, FactKind, SecretError, SigningKey, Template, TemplateError, validate_headers,
};

use crate::bounds::{MAX_ADDRESS_BYTES, MAX_NAME_CHARS, MAX_PASSWORD_BYTES, MAX_USERNAME_BYTES};
use crate::model::{ContentType, SecretEdit, WebhookEdit};
use crate::refusal::{
    BasicField, HeaderProblem, HeaderReason, TemplateField, TemplateProblem, WebhookRefusal,
};

// Whether an event is one Weaver raises, and so one a webhook may be sent
// for. NZB_NAMED is only a name a script's settings know.
pub(crate) fn offered(event: QueueEvent) -> bool {
    event != QueueEvent::NzbNamed
}

pub(crate) fn template_kind(kind: facts::FactKind) -> FactKind {
    match kind {
        facts::FactKind::Text => FactKind::Text,
        facts::FactKind::List => FactKind::List,
    }
}

// The kind of the fact `name` where one of `events` has it.
pub(crate) fn known_kind(
    events: impl IntoIterator<Item = QueueEvent>,
    name: &str,
) -> Option<FactKind> {
    events.into_iter().find_map(|event| {
        fact_names(event)
            .into_iter()
            .find(|(known, _)| *known == name)
            .map(|(_, kind)| template_kind(kind))
    })
}

pub(crate) fn body_escape(content_type: ContentType) -> Escape {
    match content_type {
        ContentType::Json => Escape::Json,
        ContentType::Form => Escape::Url,
        ContentType::Text => Escape::None,
    }
}

// `text` as a template of a webhook sent for `events`.
pub(crate) fn template(
    field: TemplateField,
    text: &str,
    content_type: ContentType,
    events: &[QueueEvent],
) -> Result<Template, TemplateProblem> {
    let escape = match field {
        TemplateField::Address => Escape::Url,
        TemplateField::Body => body_escape(content_type),
    };
    let read = || {
        if field == TemplateField::Address && text.len() > MAX_ADDRESS_BYTES {
            return Err(TemplateError::TooLong {
                limit: MAX_ADDRESS_BYTES,
            });
        }
        let template = Template::parse(text)?;
        template.validate(&|name| known_kind(events.iter().copied(), name), escape)?;
        Ok(template)
    };
    read().map_err(|error| TemplateProblem::of(text, error))
}

// The scheme, host and port a webhook's address always has: no fact may
// stand in them, so where a message goes is what the operator saved.
pub(crate) fn destination(address: &str) -> Option<String> {
    let (scheme, rest) = address.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let authority = &rest[..rest.find(['/', '\\', '?', '#']).unwrap_or(rest.len())];
    if authority.contains(|c: char| matches!(c, '{' | '}') || c.is_whitespace()) {
        return None;
    }
    origin(&format!("{scheme}://{authority}"))
}

impl WebhookEdit {
    // The edit as it is saved, with where it is sent, or the first thing
    // wrong with it. `feed_known` is whether the feed whose route it takes
    // exists, and `kept` whether a header's value is stored under a name.
    pub(crate) fn checked(
        mut self,
        feed_known: bool,
        kept: &dyn Fn(&str) -> bool,
    ) -> Result<CheckedEdit, WebhookRefusal> {
        self.name = self.name.trim().to_owned();
        self.address = self.address.trim().to_owned();
        if self.name.is_empty() {
            return Err(WebhookRefusal::NameRequired);
        }
        if self.name.chars().count() > MAX_NAME_CHARS {
            return Err(WebhookRefusal::NameLength);
        }
        // In the one order events are listed in, each once.
        self.events = QueueEvent::ALL
            .into_iter()
            .filter(|event| self.events.contains(event))
            .collect();
        if self.events.is_empty() {
            return Err(WebhookRefusal::NoEvents);
        }
        if let Some(event) = self.events.iter().find(|event| !offered(**event)) {
            return Err(WebhookRefusal::EventNotOffered(*event));
        }
        if !feed_known {
            return Err(WebhookRefusal::RouteUnknown);
        }
        for (field, text) in [
            (TemplateField::Address, Some(&self.address)),
            (TemplateField::Body, self.body_template.as_ref()),
        ] {
            if let Some(text) = text {
                template(field, text, self.content_type, &self.events)
                    .map_err(|problem| WebhookRefusal::TemplateInvalid(field, problem))?;
            }
        }
        let destination = destination(&self.address).ok_or(WebhookRefusal::AddressInvalid)?;
        self.username = self.username.filter(|name| !name.is_empty());
        if self.password == SecretEdit::Set(String::new()) {
            self.password = SecretEdit::Clear;
        }
        self.check_headers(kept)?;
        self.check_basic()?;
        if let SecretEdit::Set(secret) = &self.signing_secret {
            SigningKey::of(secret).map_err(|error| match error {
                SecretError::TooShort { .. } | SecretError::TooLong { .. } => {
                    WebhookRefusal::SecretLength
                }
                SecretError::NotBase64 => WebhookRefusal::SecretNotBase64,
            })?;
        }
        Ok(CheckedEdit {
            edit: self,
            destination,
        })
    }

    fn check_headers(&self, kept: &dyn Fn(&str) -> bool) -> Result<(), WebhookRefusal> {
        let refused = |problem| WebhookRefusal::HeaderInvalid(problem);
        // A value that is kept was checked when it was stored.
        validate_headers(
            self.headers
                .iter()
                .map(|header| (header.name.as_str(), header.value.as_deref().unwrap_or(""))),
        )
        .map_err(|error| refused(error.into()))?;
        let basic = self.username.is_some()
            || match self.password {
                SecretEdit::Set(_) => true,
                SecretEdit::Keep | SecretEdit::Clear => false,
            };
        for (index, header) in self.headers.iter().enumerate() {
            if basic && header.name.eq_ignore_ascii_case("authorization") {
                return Err(refused(HeaderProblem::at(index, HeaderReason::SetBySender)));
            }
            let given = match &header.value {
                Some(value) => !value.trim().is_empty(),
                None => kept(&header.name),
            };
            if !given {
                return Err(refused(HeaderProblem::at(
                    index,
                    HeaderReason::ValueMissing,
                )));
            }
        }
        Ok(())
    }

    fn check_basic(&self) -> Result<(), WebhookRefusal> {
        if let Some(username) = &self.username {
            if username.len() > MAX_USERNAME_BYTES {
                return Err(WebhookRefusal::BasicLength(BasicField::Username));
            }
            if username.contains(|c: char| c == ':' || c.is_control()) {
                return Err(WebhookRefusal::UsernameInvalid);
            }
        }
        match &self.password {
            SecretEdit::Set(password) if password.len() > MAX_PASSWORD_BYTES => {
                Err(WebhookRefusal::BasicLength(BasicField::Password))
            }
            SecretEdit::Set(_) | SecretEdit::Keep | SecretEdit::Clear => Ok(()),
        }
    }
}

// An edit that may be stored.
pub(crate) struct CheckedEdit {
    pub edit: WebhookEdit,
    pub destination: String,
}
