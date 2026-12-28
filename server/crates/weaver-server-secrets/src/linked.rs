// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The value of a secret as it is put where a text links it: the one rule for
// what may stand there, read as a text is saved and again as it is filled.

use std::borrow::Cow;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;

use crate::placeholder::{self, BraceRule, UnknownSecret};
use crate::reference::SecretId;
use crate::store::{NamedSecrets, PostProcessingSecretsQueries, SecretValue, SecretValues};

// The most characters of one.
pub const MAX_SECRET_CHARS: usize = 2_000;

// Whether `secret` can stand in any part of a request: it holds no control
// character, and is not longer than one may be.
pub fn is_secret(secret: &str) -> bool {
    secret.chars().count() <= MAX_SECRET_CHARS && !secret.chars().any(char::is_control)
}

// Why a named secret that is linked cannot be put where it is linked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkFault {
    #[error("a secret it links is gone")]
    Gone,
    #[error("a secret it links does not open with this instance's key")]
    Sealed,
    // It holds what `is_secret` refuses.
    #[error("a secret it links is too long or holds a control character")]
    Unusable,
}

// The value of `id` among `values`. It may have been changed since it was
// linked.
pub fn linked_value<'v>(values: &'v SecretValues, id: &SecretId) -> Result<&'v str, LinkFault> {
    match values.get(id) {
        Some(SecretValue::Open(value)) if is_secret(value) => Ok(value),
        Some(SecretValue::Open(_)) => Err(LinkFault::Unusable),
        Some(SecretValue::Sealed) => Err(LinkFault::Sealed),
        None => Err(LinkFault::Gone),
    }
}

// A stored text with each secret it links in place, as `write` writes it
// there. What a value holds is not read again.
pub fn filled(
    text: &str,
    rule: BraceRule,
    values: &SecretValues,
    write: &dyn Fn(&str) -> String,
) -> Result<String, LinkFault> {
    placeholder::filled(text, rule, &|id| {
        linked_value(values, id).map(|value| Cow::Owned(write(value)))
    })
}

// Why a text of the operator's cannot link the secrets it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextFault {
    // No secret has this name.
    Unknown(String),
    // The one of this name does not open, or holds what `is_secret` refuses.
    Unusable(String),
}

// The secrets some texts of the operator's name, with what they hold now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KnownSecrets {
    named: NamedSecrets,
    values: SecretValues,
}

impl KnownSecrets {
    // Those of `names`. No read is made for none.
    pub fn read(db: &Database, names: &[&str]) -> Result<Self, StateError> {
        if names.is_empty() {
            return Ok(Self::default());
        }
        let named = db.secrets_named(names)?;
        let ids: Vec<_> = names.iter().filter_map(|name| named.id(name)).collect();
        let values = db.secret_values(&ids)?;
        Ok(Self { named, values })
    }

    // `text`, as the operator wrote it, as it is stored, and what it links.
    pub fn stored(
        &self,
        text: &str,
        rule: BraceRule,
    ) -> Result<(String, Vec<SecretId>), TextFault> {
        for name in placeholder::names(text, rule) {
            let unknown = || TextFault::Unknown(name.to_owned());
            let id = self.named.id(name).ok_or_else(unknown)?;
            linked_value(&self.values, &id).map_err(|fault| match fault {
                // It went after its name was read.
                LinkFault::Gone => unknown(),
                LinkFault::Sealed | LinkFault::Unusable => TextFault::Unusable(name.to_owned()),
            })?;
        }
        placeholder::to_stored(text, rule, &|name| self.named.id(name))
            .map_err(|UnknownSecret { name, .. }| TextFault::Unknown(name))
    }

    pub fn values(&self) -> &SecretValues {
        &self.values
    }
}

#[cfg(test)]
impl KnownSecrets {
    pub(crate) fn of(secrets: &[(&str, &str, SecretValue)]) -> Self {
        let id = |id: &str| SecretId::new(id);
        Self {
            named: secrets
                .iter()
                .map(|(name, at, _)| (*name, id(at)))
                .collect(),
            values: secrets
                .iter()
                .map(|(_, at, value)| (id(at), value.clone()))
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_links_only_secrets_that_are_there_and_can_be_put_in_it() {
        let open = |value: &str| SecretValue::Open(value.to_owned());
        let known = KnownSecrets::of(&[
            ("Token", "a1", open("k")),
            ("Lines", "b2", open("a\nb")),
            ("Shut", "c3", SecretValue::Sealed),
        ]);
        let stored = |text: &str| known.stored(text, BraceRule::Plain);
        assert_eq!(
            stored("a {secret:token} b"),
            Ok(("a {secret:a1} b".into(), vec![SecretId::new("a1")]))
        );
        assert_eq!(stored("a {b}"), Ok(("a {b}".into(), vec![])));
        for (name, fault) in [
            ("Nobody", TextFault::Unknown("Nobody".into())),
            ("a1", TextFault::Unknown("a1".into())),
            ("Lines", TextFault::Unusable("Lines".into())),
            ("Shut", TextFault::Unusable("Shut".into())),
        ] {
            assert_eq!(stored(&format!("{{secret:{name}}}")), Err(fault));
        }
    }

    #[test]
    fn a_text_is_filled_or_says_why_not() {
        let value = |held: &str| SecretValue::Open(held.to_owned());
        let of = |held| SecretValues::from_iter([(SecretId::new("a1"), held)]);
        let fill = |values: &SecretValues| {
            filled("/x/{secret:a1}/{y}", BraceRule::Plain, values, &|value| {
                value.replace('/', "%2F")
            })
        };
        assert_eq!(
            fill(&of(value("k/{secret:a1}"))).as_deref(),
            Ok("/x/k%2F{secret:a1}/{y}")
        );
        for (values, fault) in [
            (SecretValues::default(), LinkFault::Gone),
            (of(SecretValue::Sealed), LinkFault::Sealed),
            (of(value("a\nb")), LinkFault::Unusable),
            (
                of(value(&"a".repeat(MAX_SECRET_CHARS + 1))),
                LinkFault::Unusable,
            ),
        ] {
            assert_eq!(fill(&values), Err(fault));
        }
    }
}
