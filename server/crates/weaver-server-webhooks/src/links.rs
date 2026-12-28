// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The named secrets a webhook links: `{secret:NAME}` in its address, its
// body and its headers' values, and a whole password or signing secret. The
// operator writes a name, and the secret's id is what is stored.

use std::collections::BTreeSet;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_secrets::placeholder::{self, UnknownSecret, written_offset};
use weaver_server_secrets::{
    BraceRule, NamedSecrets, PostProcessingSecretsQueries, SecretId, SecretValue, SecretValues,
};

use crate::check::CheckedEdit;
use crate::model::{SecretEdit, SecretSlot, StoredSecret, Webhook, WebhookEdit, WebhookHeader};
use crate::refusal::{
    HeaderProblem, HeaderReason, TemplateField, TemplateProblem, TemplateProblemCode,
    WebhookRefusal,
};

// How the texts of a webhook write a brace.
pub(crate) const IN_TEMPLATE: BraceRule = BraceRule::DoubledAreLiteral;
pub(crate) const IN_HEADER: BraceRule = BraceRule::Plain;

pub(crate) fn sql<D: PostprocDatabase>(db: &D) -> &SqlDatabase {
    std::borrow::Borrow::borrow(db)
}

// A template with its secrets by id, and as it was written.
pub(crate) struct LinkedTemplate {
    pub stored: String,
    pub links: Vec<SecretId>,
    written: String,
}

impl LinkedTemplate {
    pub(crate) fn of(written: String, named: &NamedSecrets) -> Result<Self, TemplateProblem> {
        match placeholder::to_stored(&written, IN_TEMPLATE, &|name| named.id(name)) {
            Ok((stored, links)) => Ok(Self {
                stored,
                links,
                written,
            }),
            Err(UnknownSecret { name, offset }) => Err(TemplateProblem {
                code: TemplateProblemCode::SecretUnknown,
                offset: Some(offset),
                limit: None,
                filter: None,
                name: Some(name),
            }),
        }
    }

    // A problem of the stored text, at its place in what was written.
    pub(crate) fn as_written(&self, problem: TemplateProblem) -> TemplateProblem {
        TemplateProblem {
            offset: problem
                .offset
                .map(|at| written_offset(&self.written, &self.stored, IN_TEMPLATE, at)),
            ..problem
        }
    }
}

// An edit whose texts link secrets by id.
pub(crate) struct LinkedEdit {
    // Its address and body are those below.
    pub edit: WebhookEdit,
    pub address: LinkedTemplate,
    pub body: Option<LinkedTemplate>,
    // What it links itself. A header or a secret it keeps may link more.
    pub links: Vec<(SecretSlot, SecretId)>,
}

impl LinkedEdit {
    pub(crate) fn of<D: PostprocDatabase>(
        db: &D,
        mut edit: WebhookEdit,
    ) -> Result<Self, StateError> {
        let address = std::mem::take(&mut edit.address).trim().to_owned();
        let body = edit.body_template.take();
        let named = {
            let templates = std::iter::once(&address).chain(&body);
            let values = edit
                .headers
                .iter()
                .filter_map(|header| header.value.as_ref());
            let names: Vec<_> = templates
                .flat_map(|text| placeholder::names(text, IN_TEMPLATE))
                .chain(values.flat_map(|text| placeholder::names(text, IN_HEADER)))
                .collect();
            sql(db).secrets_named(&names)?
        };
        let refused = |field| {
            move |problem| StateError::from(WebhookRefusal::TemplateInvalid(field, problem))
        };
        let address =
            LinkedTemplate::of(address, &named).map_err(refused(TemplateField::Address))?;
        let body = body
            .map(|body| LinkedTemplate::of(body, &named).map_err(refused(TemplateField::Body)))
            .transpose()?;
        let mut links = Vec::new();
        let mut link = |slot, ids: &[SecretId]| {
            links.extend(ids.iter().map(|id| (slot, id.clone())));
        };
        link(SecretSlot::Address, &address.links);
        if let Some(body) = &body {
            link(SecretSlot::Body, &body.links);
        }
        for (index, header) in edit.headers.iter_mut().enumerate() {
            let Some(value) = &mut header.value else {
                continue;
            };
            let (stored, ids) = placeholder::to_stored(value, IN_HEADER, &|name| named.id(name))
                .map_err(|UnknownSecret { name, .. }| {
                    WebhookRefusal::HeaderInvalid(HeaderProblem {
                        name: Some(name),
                        ..HeaderProblem::at(index, HeaderReason::SecretUnknown)
                    })
                })?;
            *value = stored;
            link(SecretSlot::Header, &ids);
        }
        for (slot, secret) in [
            (SecretSlot::Password, &edit.password),
            (SecretSlot::Signing, &edit.signing_secret),
        ] {
            match secret {
                SecretEdit::Link(id) => link(slot, std::slice::from_ref(id)),
                SecretEdit::Keep | SecretEdit::Clear | SecretEdit::Set(_) => {}
            }
        }
        edit.address.clone_from(&address.stored);
        edit.body_template = body.as_ref().map(|body| body.stored.clone());
        Ok(Self {
            edit,
            address,
            body,
            links,
        })
    }

    // What the secrets linked whole hold, for the checks a typed one goes
    // through.
    pub(crate) fn whole_values<D: PostprocDatabase>(
        &self,
        db: &D,
    ) -> Result<SecretValues, StateError> {
        let ids: Vec<_> = self
            .links
            .iter()
            .filter(|(slot, _)| match slot {
                SecretSlot::Password | SecretSlot::Signing => true,
                SecretSlot::Address | SecretSlot::Header | SecretSlot::Body => false,
            })
            .map(|(_, id)| id.clone())
            .collect();
        sql(db).secret_values(&ids)
    }
}

// The secrets `checked`, saved over `stored`, links: those it names, and those
// in what it keeps.
pub(crate) fn links_after(checked: &CheckedEdit, stored: Option<&Webhook>) -> BTreeSet<SecretId> {
    let mut links: BTreeSet<_> = checked.links.iter().map(|(_, id)| id.clone()).collect();
    let Some(stored) = stored else {
        return links;
    };
    let edit = &checked.edit;
    for (edit, credential) in [
        (&edit.password, &stored.password),
        (&edit.signing_secret, &stored.signing_secret),
    ] {
        match edit {
            SecretEdit::Keep => {
                links.extend(credential.linked().map(|linked| SecretId::new(&linked.id)));
            }
            SecretEdit::Clear | SecretEdit::Set(_) | SecretEdit::Link(_) => {}
        }
    }
    for kept in edit.headers.iter().filter(|header| header.value.is_none()) {
        let named = |header: &&WebhookHeader| header.name.eq_ignore_ascii_case(&kept.name);
        for header in stored.headers.iter().filter(named) {
            match &header.value {
                StoredSecret::Open(value) => links.extend(placeholder::ids(value, IN_HEADER)),
                // What it links cannot be read out of it: any the webhook
                // links may be in it.
                StoredSecret::Sealed => {
                    links.extend(
                        stored
                            .secrets
                            .iter()
                            .map(|linked| SecretId::new(&linked.id)),
                    );
                }
                StoredSecret::None => {}
            }
        }
    }
    links
}

// The value of the secret linked whole as `slot`.
pub(crate) fn whole<'v>(
    values: &'v SecretValues,
    slot: SecretSlot,
    id: &SecretId,
) -> Result<&'v str, WebhookRefusal> {
    match values.get(id) {
        Some(SecretValue::Open(value)) => Ok(value),
        Some(SecretValue::Sealed) => Err(WebhookRefusal::SecretUnusable(slot)),
        None => Err(WebhookRefusal::SecretUnknown(slot)),
    }
}

// A stored template as the operator edits it.
pub(crate) fn shown(webhook: &Webhook, text: &str) -> String {
    placeholder::to_shown(text, IN_TEMPLATE, &|id| {
        webhook
            .secrets
            .iter()
            .find(|linked| linked.id == id.as_str())
            .map(|linked| linked.name.clone())
    })
}

#[cfg(test)]
mod tests {
    use weaver_server_postproc::post_processing::handlers::WebhookId;
    use weaver_server_postproc::post_processing::model::QueueEvent;
    use weaver_server_secrets::SecretRef;

    use super::*;
    use crate::model::{ContentType, Credential, HeaderEdit, Method, WebhookRoute};

    fn token() -> SecretRef {
        SecretRef {
            id: "a1".into(),
            name: "Token".into(),
        }
    }

    // One that links a secret in its address and nowhere else.
    fn stored() -> Webhook {
        Webhook {
            id: WebhookId(1),
            name: "Chat".into(),
            enabled: true,
            events: vec![QueueEvent::RouteDown],
            method: Method::Post,
            address: StoredSecret::Open("https://chat.test/{secret:a1}".into()),
            destination: "https://chat.test:443".into(),
            route: WebhookRoute::Outbound,
            content_type: ContentType::Json,
            body_template: None,
            headers: Vec::new(),
            username: None,
            password: Credential::Typed(StoredSecret::None),
            signing_secret: Credential::Typed(StoredSecret::None),
            secrets: vec![token()],
        }
    }

    // An edit that names no secret, and keeps all it does not hold.
    fn plain() -> CheckedEdit {
        CheckedEdit {
            edit: WebhookEdit {
                name: "Chat".into(),
                enabled: true,
                events: vec![QueueEvent::RouteDown],
                method: Method::Post,
                address: "https://other.test/".into(),
                route: WebhookRoute::Outbound,
                content_type: ContentType::Json,
                body_template: None,
                headers: Vec::new(),
                username: None,
                password: SecretEdit::Keep,
                signing_secret: SecretEdit::Keep,
            },
            destination: "https://other.test:443".into(),
            links: Vec::new(),
        }
    }

    fn links_any(checked: &CheckedEdit, stored: &Webhook) -> bool {
        !links_after(checked, Some(stored)).is_empty()
    }

    #[test]
    fn what_an_edit_keeps_links_what_it_linked() {
        // The address is given anew, so the link in it is gone.
        assert!(!links_any(&plain(), &stored()));
        let mut named = plain();
        named.links = vec![(SecretSlot::Body, SecretId::new("a1"))];
        assert!(links_any(&named, &stored()));

        let mut password = stored();
        password.password = Credential::Linked(token());
        assert!(links_any(&plain(), &password));
        let mut signing = stored();
        signing.signing_secret = Credential::Linked(token());
        assert!(links_any(&plain(), &signing));
        for given in [SecretEdit::Clear, SecretEdit::Set("typed".into())] {
            let mut edit = plain();
            edit.edit.password = given.clone();
            edit.edit.signing_secret = given;
            assert!(!links_any(&edit, &password) && !links_any(&edit, &signing));
        }

        for (value, links) in [
            (StoredSecret::Open("Bearer {secret:a1}".into()), true),
            (StoredSecret::Open("Bearer typed".into()), false),
            (StoredSecret::Sealed, true),
        ] {
            let mut header = stored();
            header.headers = vec![WebhookHeader {
                name: "X-Key".into(),
                value,
            }];
            let mut edit = plain();
            // One left out is dropped, one given a value is replaced.
            assert!(!links_any(&edit, &header));
            edit.edit.headers = vec![HeaderEdit {
                name: "x-key".into(),
                value: Some("typed".into()),
            }];
            assert!(!links_any(&edit, &header));
            edit.edit.headers[0].value = None;
            assert_eq!(links_any(&edit, &header), links);
        }
    }
}
