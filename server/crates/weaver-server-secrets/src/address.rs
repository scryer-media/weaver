// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An address that links secrets past its host: read as the operator writes
// it, kept with their ids, shown with their names, and filled only where it is
// asked. A filled address holds secrets: it is not written to a log or stored.

use std::collections::BTreeMap;

use url::Url;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_webhook_message::Escape;

use crate::linked::{self, KnownSecrets, LinkFault, TextFault};
use crate::placeholder::{self, BraceRule, Piece};
use crate::reference::SecretId;
use crate::store::SecretValues;

// A brace of no placeholder is sent as it is.
const BRACES: BraceRule = BraceRule::Plain;

// The parts of an address that may link a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parts {
    Path,
    PathAndQuery,
}

// Why an address cannot hold the placeholders it does.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AddressFault {
    // It is no URL, whatever they stand for.
    #[error("the URL is none, whatever the secrets it links hold")]
    Url,
    // One is outside the parts that may hold one.
    #[error("the URL links a secret outside its path and its query")]
    Misplaced,
    // It links a secret by this name, which none has.
    #[error("no secret is named {0}")]
    Unknown(String),
    // The secret of this name holds what cannot stand in an address, or does
    // not open.
    #[error("the secret {0} is too long, holds a control character or does not open")]
    Unusable(String),
}

impl From<TextFault> for AddressFault {
    fn from(fault: TextFault) -> Self {
        match fault {
            TextFault::Unknown(name) => Self::Unknown(name),
            TextFault::Unusable(name) => Self::Unusable(name),
        }
    }
}

// The names of the secrets `address` links, as the operator wrote it.
pub fn names(address: &str) -> Vec<&str> {
    placeholder::names(address, BRACES).collect()
}

// The secrets a stored address links.
pub fn ids(address: &str) -> Vec<SecretId> {
    placeholder::ids(address, BRACES).collect()
}

// Whether each secret `address` links is in one of its `parts`: whom it is
// asked at is the same, whatever they hold.
pub fn check_placement(address: &str, parts: Parts) -> Result<(), AddressFault> {
    if names(address).is_empty() {
        return Ok(());
    }
    let with = |value: &str| {
        let filled = placeholder::pieces(address, BRACES).map(|piece| match piece {
            Piece::Text(text) => text,
            Piece::Secret { .. } => value,
        });
        Url::parse(&filled.collect::<String>()).map_err(|_| AddressFault::Url)
    };
    let (one, other) = (with("1")?, with("2")?);
    let fixed = |url: &Url| {
        let part = |part: Option<&str>| part.map(str::to_owned);
        let query = match parts {
            Parts::Path => part(url.query()),
            Parts::PathAndQuery => None,
        };
        (
            url.scheme().to_owned(),
            url.username().to_owned(),
            part(url.password()),
            part(url.host_str()),
            url.port(),
            query,
            part(url.fragment()),
        )
    };
    if fixed(&one) == fixed(&other) {
        Ok(())
    } else {
        Err(AddressFault::Misplaced)
    }
}

// `address`, as the operator wrote it, as it is stored: each secret by its id.
pub fn stored(
    address: &str,
    parts: Parts,
    known: &KnownSecrets,
) -> Result<(String, Vec<SecretId>), AddressFault> {
    check_placement(address, parts)?;
    Ok(known.stored(address, BRACES)?)
}

// A stored address as the operator edits it.
pub fn shown(address: &str, names: &BTreeMap<SecretId, String>) -> String {
    placeholder::to_shown(address, BRACES, &|id| names.get(id).cloned())
}

// A stored address with every value in its place, escaped for it.
pub fn filled(address: &str, values: &SecretValues) -> Result<String, LinkFault> {
    linked::filled(address, BRACES, values, &|value| Escape::Url.text(value))
}

// An address of the operator's, checked, with what its secrets hold now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkedAddress {
    pub stored: String,
    pub secrets: Vec<SecretId>,
    known: KnownSecrets,
}

impl LinkedAddress {
    // `address`, which may link the secrets of `db` in its `parts`. One that
    // links none is as it was written, and no read is made for it.
    pub fn read(
        db: &Database,
        address: &str,
        parts: Parts,
    ) -> Result<Result<Self, AddressFault>, StateError> {
        let known = KnownSecrets::read(db, &names(address))?;
        Ok(
            stored(address, parts, &known).map(|(stored, secrets)| Self {
                stored,
                secrets,
                known,
            }),
        )
    }

    pub fn filled(&self) -> Result<String, LinkFault> {
        filled(&self.stored, self.known.values())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::SecretValue;

    fn saved(address: &str, parts: Parts) -> Result<(String, Vec<SecretId>), AddressFault> {
        let held = SecretValue::Open("k".into());
        stored(address, parts, &KnownSecrets::of(&[("Token", "a1", held)]))
    }

    #[test]
    fn a_secret_stands_in_the_path_and_the_query_alone() {
        for url in [
            "https://h.test/{secret:Token}/feed",
            "https://h.test/feed?a={x}&k={secret: token }",
            "http://user:word@h.test:81?{secret:Token}#end",
        ] {
            let (stored, linked) = saved(url, Parts::PathAndQuery).unwrap();
            assert!(stored.contains("{secret:a1}"), "{stored}");
            assert_eq!(linked, [SecretId::new("a1")]);
        }
        use AddressFault::{Misplaced, Unknown, Url};
        for (url, fault) in [
            ("https://{secret:Token}/feed", Misplaced),
            ("https://{secret:Token}.h.test/feed", Misplaced),
            ("https://h.test:{secret:Token}/feed", Misplaced),
            ("https://h.test:8{secret:Token}/feed", Misplaced),
            ("https://{secret:Token}@h.test/feed", Misplaced),
            ("https://user:{secret:Token}@h.test/feed", Misplaced),
            ("https://h.test/feed#{secret:Token}", Misplaced),
            ("https:\\\\{secret:Token}/feed", Misplaced),
            ("h{secret:Token}://h.test/feed", Misplaced),
            ("{secret:Token}", Url),
            ("https://h.test/{secret:Nobody}", Unknown("Nobody".into())),
        ] {
            assert_eq!(saved(url, Parts::PathAndQuery), Err(fault), "{url}");
        }
        let plain = "https://h.test/{a}{secret:}";
        assert_eq!(
            saved(plain, Parts::PathAndQuery),
            Ok((plain.into(), vec![]))
        );
    }

    #[test]
    fn one_that_stands_in_the_path_alone_may_not_stand_in_the_query() {
        assert!(saved("https://h.test/{secret:Token}/q", Parts::Path).is_ok());
        assert_eq!(
            saved("https://h.test/q?k={secret:Token}", Parts::Path),
            Err(AddressFault::Misplaced)
        );
    }
}
