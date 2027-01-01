// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The host a passkey is made for.

use scryer_media_auth::passkey::{Webauthn, WebauthnBuilder, WebauthnError};
use url::{Host, Url};
use weaver_server_base::UrlScheme;

const NAME: &str = "Weaver";
const LOCALHOST: &str = "localhost";

#[derive(Debug, Clone)]
pub struct RelyingParty {
    id: String,
    origin: Url,
}

impl RelyingParty {
    // `None` where a browser has no passkeys: an address in place of a host
    // name, or plain `http` anywhere but on `localhost`.
    pub fn from_origin(origin: &str) -> Option<Self> {
        let origin = Url::parse(origin).ok()?;
        let id = match origin.host()? {
            Host::Domain(name) => name.to_string(),
            Host::Ipv4(_) | Host::Ipv6(_) => return None,
        };
        let secure = match UrlScheme::of(origin.scheme()) {
            UrlScheme::Https => true,
            UrlScheme::Http => id == LOCALHOST,
            UrlScheme::Ftp
            | UrlScheme::File
            | UrlScheme::Magnet
            | UrlScheme::Udp
            | UrlScheme::Ws
            | UrlScheme::Wss
            | UrlScheme::Other => false,
        };
        secure.then_some(Self { id, origin })
    }

    // The host name, which is the relying party id.
    pub fn id(&self) -> &str {
        &self.id
    }

    pub(super) fn webauthn(&self) -> Result<Webauthn, WebauthnError> {
        WebauthnBuilder::new(&self.id, &self.origin)?
            .rp_name(NAME)
            .build()
    }
}

#[cfg(test)]
mod tests {
    use super::RelyingParty;

    #[test]
    fn passkeys_need_https_on_a_name_or_localhost() {
        for (origin, id) in [
            ("https://weaver.example", Some("weaver.example")),
            ("https://weaver.example:8443", Some("weaver.example")),
            ("https://localhost:9090", Some("localhost")),
            ("http://localhost:9090", Some("localhost")),
            ("http://weaver.example", None),
            ("http://weaver.localhost", None),
            ("http://127.0.0.1:9090", None),
            ("https://192.0.2.7", None),
            ("http://[::1]:9090", None),
            ("https://[2001:db8::7]", None),
            ("null", None),
            ("", None),
        ] {
            assert_eq!(
                RelyingParty::from_origin(origin)
                    .as_ref()
                    .map(|party| party.id()),
                id,
                "{origin}"
            );
        }
    }
}
