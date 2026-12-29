// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use reqwest::StatusCode;
use reqwest::header::CONTENT_TYPE;
use smb_share::discovery::{FetchRefused, MetadataFetch, MetadataRequest};

use crate::proxies::{Consumer, FetchFailureKind, FetchOptions, ProxyRuntime, routed_fetch};
use crate::servers::connectivity::SERVER_CONNECT_TIMEOUT;

// The most of an answer that is read, whatever a request allows.
const MAX_ANSWER: usize = 64 * 1024;

// Asks a server that answered a search what it is called, on the search's
// own route, at the address it answered from and no other.
pub struct RoutedMetadata {
    runtime: Arc<ProxyRuntime>,
}

impl RoutedMetadata {
    pub fn new(runtime: Arc<ProxyRuntime>) -> Self {
        Self { runtime }
    }
}

#[async_trait::async_trait]
impl MetadataFetch for RoutedMetadata {
    async fn post(&self, request: &MetadataRequest) -> Result<Vec<u8>, FetchRefused> {
        let url: reqwest::Url = format!("http://{}{}", request.address, request.path.as_str())
            .parse()
            .map_err(|_| FetchRefused::Unreachable)?;
        let options = FetchOptions {
            label: "SMB server search",
            timeout: SERVER_CONNECT_TIMEOUT,
            redirects: 0,
            user_agent: "weaver/0.1",
            https_only: false,
            // The search looks at the host's own networks only.
            allow_private_network: true,
        };
        let response = routed_fetch(
            &self.runtime,
            Consumer::ShareDiscovery,
            &url,
            &options,
            |builder, url, _| {
                let (client, _) = builder.build_split();
                client
                    .post(url.clone())
                    .header(CONTENT_TYPE, request.content_type)
                    .body(request.body.clone())
            },
        )
        .await
        .map_err(|failure| refused(failure.kind))?;
        if response.status() != StatusCode::OK {
            return Err(FetchRefused::BadAnswer);
        }
        body(response, request.max_response.min(MAX_ANSWER)).await
    }
}

async fn body(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, FetchRefused> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| FetchRefused::BadAnswer)?
    {
        if chunk.len() > limit - body.len() {
            return Err(FetchRefused::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn refused(kind: FetchFailureKind) -> FetchRefused {
    match kind {
        FetchFailureKind::NoRoute | FetchFailureKind::RoutesChanging => FetchRefused::RouteDown,
        FetchFailureKind::Refused => FetchRefused::Refused,
        FetchFailureKind::TimedOut => FetchRefused::TimedOut,
        FetchFailureKind::Tls | FetchFailureKind::Redirect => FetchRefused::BadAnswer,
        FetchFailureKind::Resolve
        | FetchFailureKind::AddressRefused
        | FetchFailureKind::Connection
        | FetchFailureKind::Url
        | FetchFailureKind::I2pHostOffI2p
        | FetchFailureKind::OtherHostOnI2p
        | FetchFailureKind::HttpsOnI2p => FetchRefused::Unreachable,
    }
}
