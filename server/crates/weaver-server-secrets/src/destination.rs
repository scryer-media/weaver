// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where what a secret is put into is sent, and the one rule for which saves
// ask for the password lately typed: those that send a secret somewhere it was
// not sent before.

use std::collections::BTreeSet;

use url::Url;

use crate::reference::SecretId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
    Other(String),
}

impl Scheme {
    fn of(scheme: &str) -> Self {
        match scheme {
            "http" => Self::Http,
            "https" => Self::Https,
            other => Self::Other(other.to_owned()),
        }
    }
}

// The scheme, host and port an address is reached at. A port the address
// leaves out is its scheme's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Destination {
    scheme: Scheme,
    host: String,
    port: u16,
}

impl Destination {
    // None for one that is no URL, or that names no host and port: it is no
    // place that is known.
    pub fn of(address: &str) -> Option<Self> {
        let url = Url::parse(address).ok()?;
        Some(Self {
            scheme: Scheme::of(url.scheme()),
            host: url.host_str()?.to_owned(),
            port: url.port_or_known_default()?,
        })
    }
}

// Whether what is sent to `saved` goes elsewhere than to `stored`: to another
// scheme, host or port. An address that is no place that is known is
// elsewhere, even from itself.
pub fn moved(stored: &str, saved: &str) -> bool {
    match (Destination::of(stored), Destination::of(saved)) {
        (Some(stored), Some(saved)) => stored != saved,
        (None, _) | (_, None) => true,
    }
}

// Whether a save is only for who may change secrets: what is saved links one
// that was not linked before, or links any and is sent elsewhere.
pub fn directs_secret<'a>(
    before: impl IntoIterator<Item = &'a SecretId>,
    after: impl IntoIterator<Item = &'a SecretId>,
    moved: bool,
) -> bool {
    let before: BTreeSet<_> = before.into_iter().collect();
    after.into_iter().any(|id| moved || !before.contains(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_moves_by_its_scheme_host_or_port_alone() {
        let stored = "https://h.test/api?q=x";
        for (saved, elsewhere) in [
            (stored, false),
            ("https://H.test:443/{secret:a1}/other", false),
            ("https://h.test:8443/api?q=x", true),
            ("http://h.test:443/api?q=x", true),
            ("ftp://h.test:443/api?q=x", true),
            ("https://h.test.example/api?q=x", true),
            ("h.test/api", true),
            ("file:///api", true),
            ("", true),
        ] {
            assert_eq!(moved(stored, saved), elsewhere, "{saved}");
            assert_eq!(moved(saved, stored), elsewhere, "{saved}");
        }
        assert!(moved("/srv/list", "/srv/list"));
    }

    #[test]
    fn a_save_directs_a_secret_it_adds_or_moves() {
        let [a, b] = ["a1", "b2"].map(SecretId::new);
        let none: [&SecretId; 0] = [];
        for (before, after, moves, directs) in [
            (&none[..], &none[..], true, false),
            (&[&a], &none, true, false),
            (&[&a], &[&a], false, false),
            (&[&a], &[&a], true, true),
            (&[&a], &[&a, &b], false, true),
            (&none, &[&a], false, true),
            (&[&a, &b], &[&b], false, false),
        ] {
            let (before, after) = (before.iter().copied(), after.iter().copied());
            assert_eq!(directs_secret(before, after, moves), directs);
        }
    }
}
