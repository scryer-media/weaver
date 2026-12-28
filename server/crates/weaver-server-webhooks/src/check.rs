// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a webhook is checked for as it is saved, and what its templates are
// read against.

use weaver_server_postproc::post_processing::facts::{self, fact_names, origin};
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_secrets::{SecretId, SecretValues};
use weaver_server_webhook_message::{
    Escape, FactKind, SecretError, SigningKey, Template, TemplateError, validate_headers,
};

use crate::bounds::{MAX_ADDRESS_BYTES, MAX_NAME_CHARS, MAX_PASSWORD_BYTES, MAX_USERNAME_BYTES};
use crate::links::{LinkedEdit, whole};
use crate::model::{ContentType, SecretEdit, SecretSlot, WebhookEdit};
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

// Whether what is sent to `saved` goes elsewhere than to `stored`: another
// scheme, host or port. Both are destinations; one that is none is no place
// that is known, so it is elsewhere.
pub(crate) fn moved(stored: &str, saved: &str) -> bool {
    match (url::Url::parse(stored), url::Url::parse(saved)) {
        (Ok(stored), Ok(saved)) => stored.origin() != saved.origin(),
        (Err(_), _) | (_, Err(_)) => true,
    }
}

fn signing_key(secret: &str) -> Result<(), WebhookRefusal> {
    match SigningKey::of(secret) {
        Ok(_) => Ok(()),
        Err(SecretError::TooShort { .. } | SecretError::TooLong { .. }) => {
            Err(WebhookRefusal::SecretLength)
        }
        Err(SecretError::NotBase64) => Err(WebhookRefusal::SecretNotBase64),
    }
}

impl LinkedEdit {
    // The edit as it is saved, with where it is sent, or the first thing
    // wrong with it. `feed_known` is whether the feed whose route it takes
    // exists, `kept` whether a header's value is stored under a name, and
    // `values` holds the secrets it links whole.
    pub(crate) fn checked(
        self,
        feed_known: bool,
        kept: &dyn Fn(&str) -> bool,
        values: &SecretValues,
    ) -> Result<CheckedEdit, WebhookRefusal> {
        let Self {
            mut edit,
            address,
            body,
            links,
        } = self;
        edit.name = edit.name.trim().to_owned();
        if edit.name.is_empty() {
            return Err(WebhookRefusal::NameRequired);
        }
        if edit.name.chars().count() > MAX_NAME_CHARS {
            return Err(WebhookRefusal::NameLength);
        }
        // In the one order events are listed in, each once.
        edit.events = QueueEvent::ALL
            .into_iter()
            .filter(|event| edit.events.contains(event))
            .collect();
        if edit.events.is_empty() {
            return Err(WebhookRefusal::NoEvents);
        }
        if let Some(event) = edit.events.iter().find(|event| !offered(**event)) {
            return Err(WebhookRefusal::EventNotOffered(*event));
        }
        if !feed_known {
            return Err(WebhookRefusal::RouteUnknown);
        }
        for (field, text) in [
            (TemplateField::Address, Some(&address)),
            (TemplateField::Body, body.as_ref()),
        ] {
            if let Some(text) = text {
                template(field, &text.stored, edit.content_type, &edit.events).map_err(
                    |problem| WebhookRefusal::TemplateInvalid(field, text.as_written(problem)),
                )?;
            }
        }
        let destination = destination(&edit.address).ok_or(WebhookRefusal::AddressInvalid)?;
        edit.username = edit.username.filter(|name| !name.is_empty());
        if edit.password == SecretEdit::Set(String::new()) {
            edit.password = SecretEdit::Clear;
        }
        edit.check_headers(kept)?;
        edit.check_basic(values)?;
        match &edit.signing_secret {
            SecretEdit::Set(secret) => signing_key(secret)?,
            SecretEdit::Link(id) => signing_key(whole(values, SecretSlot::Signing, id)?)?,
            SecretEdit::Keep | SecretEdit::Clear => {}
        }
        Ok(CheckedEdit {
            edit,
            destination,
            links,
        })
    }
}

impl WebhookEdit {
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
                SecretEdit::Set(_) | SecretEdit::Link(_) => true,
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

    fn check_basic(&self, values: &SecretValues) -> Result<(), WebhookRefusal> {
        if let Some(username) = &self.username {
            if username.len() > MAX_USERNAME_BYTES {
                return Err(WebhookRefusal::BasicLength(BasicField::Username));
            }
            if username.contains(|c: char| c == ':' || c.is_control()) {
                return Err(WebhookRefusal::UsernameInvalid);
            }
        }
        let password = match &self.password {
            SecretEdit::Set(password) => password,
            SecretEdit::Link(id) => whole(values, SecretSlot::Password, id)?,
            SecretEdit::Keep | SecretEdit::Clear => return Ok(()),
        };
        if password.len() > MAX_PASSWORD_BYTES {
            return Err(WebhookRefusal::BasicLength(BasicField::Password));
        }
        Ok(())
    }
}

// An edit that may be stored.
pub(crate) struct CheckedEdit {
    pub edit: WebhookEdit,
    pub destination: String,
    pub links: Vec<(SecretSlot, SecretId)>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_webhook_moves_by_its_scheme_host_or_port_alone() {
        let stored = destination("https://chat.test/a/{name}").unwrap();
        for (address, elsewhere) in [
            ("https://chat.test/b?of={event}", false),
            ("HTTPS://Chat.Test:443", false),
            ("https://chat.test:8443/a/{name}", true),
            ("http://chat.test:443/a/{name}", true),
            ("http://chat.test/a/{name}", true),
            ("https://chat.test.example/a/{name}", true),
        ] {
            let saved = destination(address).unwrap();
            assert_eq!(moved(&stored, &saved), elsewhere, "{address}");
        }
        assert!(moved("", &stored));
    }
}
