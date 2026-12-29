// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Who may use the proxy browsers reach I2P sites through, and the file that
// points a browser at it. The proxy itself listens on a port of its own.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::Extension;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use weaver_server_core::Database;
use weaver_server_core::auth::{hash_api_key, verify_api_key_hash};
use weaver_server_core::persistence::i2p::{BrowsingLogin, BrowsingSettings, BrowsingStore};
use weaver_server_core::proxies::browsing_proxy::{
    Admission, BrowsingGate, CHECK_HOST, Gate, HeaderValue,
};
use weaver_server_core::security::RuntimeSecurityConfig;

use super::auth::{BasicLogin, LoginRateLimiter, basic_login};

// The gate of each listener there is in turn. Failed logins are counted
// across them, and apart from those of Weaver's own sign-in.
pub(crate) struct BrowsingAccess {
    security: RuntimeSecurityConfig,
    failures: LoginRateLimiter,
}

impl BrowsingAccess {
    pub(crate) fn new(security: RuntimeSecurityConfig) -> Arc<Self> {
        Arc::new(Self {
            security,
            failures: LoginRateLimiter::default(),
        })
    }
}

impl BrowsingGate for BrowsingAccess {
    fn with_login(&self, login: Option<BrowsingLogin>) -> Arc<dyn Gate> {
        Arc::new(Admits {
            security: self.security.clone(),
            failures: self.failures.clone(),
            login: login.map(|login| Hashed {
                username: hash_api_key(&login.username),
                password: login.password_hash,
            }),
        })
    }
}

struct Hashed {
    username: [u8; 32],
    password: [u8; 32],
}

impl Hashed {
    // Both are compared whichever is wrong.
    fn matches(&self, given: &BasicLogin) -> bool {
        verify_api_key_hash(&given.username, &self.username)
            & verify_api_key_hash(&given.password, &self.password)
    }
}

struct Admits {
    security: RuntimeSecurityConfig,
    failures: LoginRateLimiter,
    login: Option<Hashed>,
}

impl Gate for Admits {
    fn admit(&self, peer: SocketAddr, credentials: Option<&HeaderValue>) -> Admission {
        if self.security.refuses_other_device(Some(peer)) {
            return Admission::OtherDevicesOff(super::pairing::other_devices_off_json().into());
        }
        let address = peer.ip().to_canonical();
        if address.is_loopback() {
            return Admission::Granted;
        }
        let client = address.to_string();
        if self.failures.too_many_from(&client) {
            return Admission::TooManyFailures;
        }
        // A browser first asks without a login, to be told one is needed.
        let Some(credentials) = credentials else {
            return Admission::LoginNeeded;
        };
        let right = match (basic_login(credentials), &self.login) {
            (Ok(Some(given)), Some(login)) => login.matches(&given),
            (Ok(Some(_)), None) | (Ok(None) | Err(_), _) => false,
        };
        if right {
            self.failures.record_success_from(&client);
            Admission::Granted
        } else {
            self.failures.record_failure_from(&client);
            Admission::LoginNeeded
        }
    }
}

// `GET /i2p/proxy.pac`. Public, because a browser fetches it with no
// credential: it names the host it was asked on and the proxy's port, and is
// there only while browsing is on.
pub(super) async fn proxy_pac_handler(
    Extension(db): Extension<Database>,
    headers: HeaderMap,
) -> Response {
    let settings = match browsing_on(&db).await {
        Ok(settings) => settings,
        Err(status) => return status.into_response(),
    };
    let host = super::routes::host_header_authority(&headers)
        .ok()
        .flatten()
        .and_then(|authority| plain_host(authority.host()));
    let Some(host) = host else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    (
        [
            (header::CONTENT_TYPE, "application/x-ns-proxy-autoconfig"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        proxy_pac(&host, settings.port.get()),
    )
        .into_response()
}

// The settings of browsing while it is on. What is served with it is not found
// while it is off, or in a build without it.
pub(super) async fn browsing_on(db: &Database) -> Result<BrowsingSettings, StatusCode> {
    if db.i2p_browsing().required().is_err() {
        return Err(StatusCode::NOT_FOUND);
    }
    let settings = BrowsingStore::new(db.datastore()).settings().await;
    let settings = settings.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    settings
        .enabled
        .then_some(settings)
        .ok_or(StatusCode::NOT_FOUND)
}

// `host` as an address has it, or none if it has a character that no host
// has: it is written into a script and a policy.
pub(super) fn plain_host(host: &str) -> Option<String> {
    if let Ok(address) = host.parse::<std::net::Ipv6Addr>() {
        return Some(format!("[{address}]"));
    }
    let safe = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_');
    (!host.is_empty() && host.bytes().all(safe)).then(|| host.to_owned())
}

fn proxy_pac(host: &str, port: u16) -> String {
    format!(
        "function FindProxyForURL(url, host) {{\n\
         \x20 if (/\\.i2p\\.?$/i.test(host) || host === \"{CHECK_HOST}\") {{\n\
         \x20   return \"PROXY {host}:{port}\";\n\
         \x20 }}\n\
         \x20 return \"DIRECT\";\n\
         }}\n"
    )
}

#[cfg(test)]
#[path = "i2p_browsing/tests.rs"]
mod tests;
