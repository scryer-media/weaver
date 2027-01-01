// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A URL a speed test asks, apart from how it is told of. One that names a
// secret is asked with the secret's value and told of by its name, so what is
// printed, logged, answered or kept in a result is never the value.

use std::fmt::{self, Debug, Display, Formatter};

use url::Url;

#[derive(Clone, PartialEq, Eq)]
pub struct AskedUrl {
    url: Url,
    // The URL as the operator wrote it, when it names a secret.
    named: Option<String>,
}

impl AskedUrl {
    // `url`, which holds the value of each secret `named` names.
    pub fn naming(url: Url, named: String) -> Self {
        Self {
            url,
            named: Some(named),
        }
    }

    // The URL to ask. One that `holds_secret` is not to be told of.
    pub fn url(&self) -> &Url {
        &self.url
    }

    pub fn holds_secret(&self) -> bool {
        self.named.is_some()
    }
}

impl From<Url> for AskedUrl {
    fn from(url: Url) -> Self {
        Self { url, named: None }
    }
}

impl From<&Url> for AskedUrl {
    fn from(url: &Url) -> Self {
        url.clone().into()
    }
}

impl From<&AskedUrl> for AskedUrl {
    fn from(url: &AskedUrl) -> Self {
        url.clone()
    }
}

impl Display for AskedUrl {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.named {
            Some(named) => f.write_str(named),
            None => Display::fmt(&self.url, f),
        }
    }
}

impl Debug for AskedUrl {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "AskedUrl({self})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_that_names_a_secret_is_told_of_by_the_name() {
        let filled = Url::parse("https://speed.example/v4lue/file.bin").unwrap();
        let named = "https://speed.example/{secret:Token}/file.bin";
        let asked = AskedUrl::naming(filled.clone(), named.into());
        assert_eq!(asked.url(), &filled);
        assert!(asked.holds_secret());
        assert_eq!(asked.to_string(), named);
        assert_eq!(format!("{asked:?}"), format!("AskedUrl({named})"));
        let plain = AskedUrl::from(&filled);
        assert!(!plain.holds_secret());
        assert_eq!(plain.to_string(), filled.as_str());
    }
}
