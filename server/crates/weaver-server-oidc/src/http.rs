// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one seam to the network, and the address rules every provider URL
// follows.

use std::net::IpAddr;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use url::Url;

use crate::error::{Endpoint, OidcError};
use crate::secret::Secret;

// One request to the provider.
#[derive(Clone)]
pub struct OidcRequest {
    pub url: Url,
    pub body: RequestBody,
    // The whole `Authorization` header value.
    pub authorization: Option<Secret>,
    // The largest answer body to read, in bytes.
    pub limit: usize,
}

#[derive(Clone)]
pub enum RequestBody {
    // A GET.
    None,
    // A POST of an `application/x-www-form-urlencoded` body.
    Form(Secret),
}

impl std::fmt::Debug for OidcRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcRequest")
            .field("url", &RedactedUrl(&self.url))
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct OidcResponse {
    pub status: u16,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

impl std::fmt::Debug for OidcResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcResponse")
            .field("status", &self.status)
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}

// Why a request got no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportError {
    // No route, no name, no connection, or a connection that broke.
    Unreachable,
    // The provider's address is private and private addresses are not allowed.
    AddressRefused,
    // The provider's certificate was refused.
    Tls,
    Timeout,
    // The answer body is larger than the request's `limit`.
    TooLarge,
}

// Sends one bounded request to the provider. An implementation follows no
// redirect, never turns certificate checks off, bounds each request in time,
// and reads at most `limit` bytes of the answer.
#[async_trait]
pub trait OidcHttp: Send + Sync {
    async fn send(&self, request: OidcRequest) -> Result<OidcResponse, TransportError>;
}

pub(crate) async fn get(
    http: &dyn OidcHttp,
    url: &Url,
    endpoint: Endpoint,
    limit: usize,
    bearer: Option<&Secret>,
) -> Result<OidcResponse, OidcError> {
    send(
        http,
        OidcRequest {
            url: url.clone(),
            body: RequestBody::None,
            authorization: bearer.map(|token| Secret::new(format!("Bearer {}", token.expose()))),
            limit,
        },
        endpoint,
    )
    .await
}

pub(crate) async fn post_form(
    http: &dyn OidcHttp,
    url: &Url,
    endpoint: Endpoint,
    limit: usize,
    form: &[(&str, &str)],
    basic: Option<(&str, &Secret)>,
) -> Result<OidcResponse, OidcError> {
    let authorization = basic.map(|(user, password)| {
        // RFC 6749 section 2.3.1: both parts are form-encoded first.
        let credentials = format!(
            "{}:{}",
            form_encode_component(user),
            form_encode_component(password.expose())
        );
        Secret::new(format!("Basic {}", STANDARD.encode(credentials)))
    });
    send(
        http,
        OidcRequest {
            url: url.clone(),
            body: RequestBody::Form(Secret::new(form_encode(form))),
            authorization,
            limit,
        },
        endpoint,
    )
    .await
}

async fn send(
    http: &dyn OidcHttp,
    request: OidcRequest,
    endpoint: Endpoint,
) -> Result<OidcResponse, OidcError> {
    let limit = request.limit;
    let response = http.send(request).await.map_err(|error| match error {
        TransportError::Unreachable => OidcError::ProviderUnreachable { endpoint },
        TransportError::AddressRefused => OidcError::ProviderAddressRefused { endpoint },
        TransportError::Tls => OidcError::ProviderTls { endpoint },
        TransportError::Timeout => OidcError::ProviderTimeout { endpoint },
        TransportError::TooLarge => OidcError::ResponseTooLarge { endpoint, limit },
    })?;
    if response.body.len() > limit {
        return Err(OidcError::ResponseTooLarge { endpoint, limit });
    }
    Ok(response)
}

impl OidcResponse {
    // The body as a JSON object, or `ResponseMalformed`.
    pub(crate) fn json_object(
        &self,
        endpoint: Endpoint,
    ) -> Result<serde_json::Map<String, serde_json::Value>, OidcError> {
        match serde_json::from_slice(&self.body) {
            Ok(serde_json::Value::Object(map)) => Ok(map),
            Ok(_) | Err(_) => Err(OidcError::ResponseMalformed { endpoint }),
        }
    }

    pub(crate) fn content_type_is(&self, media_type: &str) -> bool {
        self.content_type.as_deref().is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|essence| essence.trim().eq_ignore_ascii_case(media_type))
        })
    }
}

// `application/x-www-form-urlencoded` serialisation of `pairs`.
pub(crate) fn form_encode(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                form_encode_component(key),
                form_encode_component(value)
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

fn form_encode_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'*' => {
                out.push(byte as char);
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

// Whether `url`'s host is `localhost` or a loopback address.
pub(crate) fn is_loopback_host(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

// A provider address: absolute, no credentials, no fragment, and `https`
// unless the host is a loopback one.
pub(crate) fn parse_provider_url(raw: &str, error: OidcError) -> Result<Url, OidcError> {
    let url = parse_client_url(raw, error.clone())?;
    if url.scheme() == "https" || is_loopback_host(&url) {
        Ok(url)
    } else {
        Err(error)
    }
}

// An address of this client (the callback): absolute `http` or
// `https`, no credentials, no fragment.
pub(crate) fn parse_client_url(raw: &str, error: OidcError) -> Result<Url, OidcError> {
    match Url::parse(raw.trim()) {
        Ok(url)
            if matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none() =>
        {
            Ok(url)
        }
        Ok(_) | Err(_) => Err(error),
    }
}

// A URL for `Debug` output: its query, which can carry `state`, `nonce`
// or a PKCE challenge, is left out.
pub(crate) struct RedactedUrl<'a>(pub &'a Url);

impl std::fmt::Debug for RedactedUrl<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let url = self.0;
        write!(f, "{}://{}", url.scheme(), url.host_str().unwrap_or(""))?;
        if let Some(port) = url.port() {
            write!(f, ":{port}")?;
        }
        f.write_str(url.path())?;
        if url.query().is_some() {
            f.write_str("?<redacted>")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn form_encoding_follows_the_urlencoded_rules() {
        assert_eq!(
            form_encode(&[("a b", "c&d=e"), ("x", "é~/")]),
            "a+b=c%26d%3De&x=%C3%A9%7E%2F"
        );
    }

    #[test]
    fn provider_urls_need_https_unless_loopback() {
        let bad = || OidcError::IssuerInvalid;
        parse_provider_url("https://idp.example.com/a", bad()).unwrap();
        parse_provider_url("http://127.0.0.1:9000/a", bad()).unwrap();
        parse_provider_url("http://[::1]:9000/a", bad()).unwrap();
        parse_provider_url("http://localhost/a", bad()).unwrap();
        assert!(parse_provider_url("http://idp.example.com/a", bad()).is_err());
        assert!(parse_provider_url("http://10.0.0.1/a", bad()).is_err());
        assert!(parse_provider_url("https://u:p@idp.example.com/a", bad()).is_err());
        assert!(parse_provider_url("https://idp.example.com/a#x", bad()).is_err());
        assert!(parse_provider_url("ftp://idp.example.com/a", bad()).is_err());
        assert!(parse_provider_url("/relative", bad()).is_err());
    }
}
