// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sign-in provider's requests, on the route saved for them.

use std::sync::Arc;
use std::time::Duration;

use weaver_server_oidc::{OidcHttp, OidcRequest, OidcResponse, RequestBody, TransportError};

use crate::proxies::{Consumer, FetchFailure, FetchFailureKind, ProxyRuntime, with_routed_client};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const LABEL: &str = "sign-in provider";

// The provider's CA certificates are not PEM certificates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnreadableCertificates;

// Sends each request over the `SignIn` route. It follows no redirect, checks
// every certificate, and never leaves by another route.
pub struct RoutedOidcHttp {
    runtime: Arc<ProxyRuntime>,
    // Trusted on top of the host's own authorities.
    authorities: Vec<reqwest::Certificate>,
}

impl RoutedOidcHttp {
    // `ca_pem` holds one or more certificates.
    pub fn new(
        runtime: Arc<ProxyRuntime>,
        ca_pem: Option<&str>,
    ) -> Result<Self, UnreadableCertificates> {
        let authorities = match ca_pem {
            None => Vec::new(),
            Some(pem) => {
                let read = reqwest::Certificate::from_pem_bundle(pem.as_bytes())
                    .map_err(|_| UnreadableCertificates)?;
                if read.is_empty() {
                    return Err(UnreadableCertificates);
                }
                read
            }
        };
        Ok(Self {
            runtime,
            authorities,
        })
    }
}

// Why an answer was not read whole.
enum SendError {
    Request(reqwest::Error),
    TooLarge,
}

#[async_trait::async_trait]
impl OidcHttp for RoutedOidcHttp {
    async fn send(&self, request: OidcRequest) -> Result<OidcResponse, TransportError> {
        let request = &request;
        let outcome = with_routed_client(
            &self.runtime,
            Consumer::SignIn,
            LABEL,
            || {
                reqwest::Client::builder()
                    .timeout(REQUEST_TIMEOUT)
                    .redirect(reqwest::redirect::Policy::none())
                    .tls_certs_merge(self.authorities.iter().cloned())
            },
            |client| async move { exchange(client, request).await },
        )
        .await;
        match outcome {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(SendError::TooLarge)) => Err(TransportError::TooLarge),
            Ok(Err(SendError::Request(error))) => {
                let kind = if weaver_nntp::tls::is_certificate_error(&error) {
                    TransportError::Tls
                } else if error.is_timeout() {
                    TransportError::Timeout
                } else {
                    TransportError::Unreachable
                };
                Err(failed(request, kind))
            }
            Err(failure) => Err(failed(request, transport_error(&failure))),
        }
    }
}

async fn exchange(
    client: reqwest::Client,
    request: &OidcRequest,
) -> Result<OidcResponse, SendError> {
    let mut builder = match &request.body {
        RequestBody::None => client.get(request.url.clone()),
        RequestBody::Form(form) => client
            .post(request.url.clone())
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form.expose().to_owned()),
    }
    .header(reqwest::header::ACCEPT, "application/json");
    if let Some(authorization) = &request.authorization {
        builder = builder.header(reqwest::header::AUTHORIZATION, authorization.expose());
    }
    let mut response = builder.send().await.map_err(SendError::Request)?;
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(SendError::Request)? {
        if chunk.len() > request.limit.saturating_sub(body.len()) {
            return Err(SendError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(OidcResponse {
        status,
        content_type,
        body,
    })
}

fn transport_error(failure: &FetchFailure) -> TransportError {
    match failure.kind {
        FetchFailureKind::AddressRefused => TransportError::AddressRefused,
        FetchFailureKind::Tls => TransportError::Tls,
        FetchFailureKind::TimedOut => TransportError::Timeout,
        FetchFailureKind::NoRoute
        | FetchFailureKind::RoutesChanging
        | FetchFailureKind::Resolve
        | FetchFailureKind::Refused
        | FetchFailureKind::Connection
        | FetchFailureKind::Url
        | FetchFailureKind::Redirect
        | FetchFailureKind::I2pHostOffI2p
        | FetchFailureKind::OtherHostOnI2p
        | FetchFailureKind::HttpsOnI2p => TransportError::Unreachable,
    }
}

// Logs the host only: a sign-in's address, body and headers carry secrets.
fn failed(request: &OidcRequest, error: TransportError) -> TransportError {
    tracing::warn!(
        host = request.url.host_str().unwrap_or_default(),
        kind = ?error,
        "sign-in provider request failed"
    );
    error
}
