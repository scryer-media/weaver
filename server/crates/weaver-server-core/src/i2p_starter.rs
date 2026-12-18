// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The operator requests the proposed list through Weaver's outbound route.
//! This never requests a reseed, changes trust or contacts a listed host.

use crate::proxies::{Consumer, FetchOptions, ProxyRuntime, read_body, routed_fetch};
use std::time::Duration;

pub const MAX_BYTES: usize = 1 << 20;
const LIST: &str =
    "https://raw.githubusercontent.com/scryer-media/weaver/main/api/i2p/starter-list.json";

#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    Download,
    Signature,
    Encoding,
}

fn signer() -> artifact_trust::RequiredSigner {
    artifact_trust::RequiredSigner {
        github_repository: "scryer-media/weaver".into(),
        github_workflow: Some(".github/workflows/i2p-starter-list.yml".into()),
        github_ref: Some("refs/heads/main".into()),
    }
}

async fn download(runtime: &ProxyRuntime, url: &str) -> Result<Vec<u8>, Failure> {
    let options = FetchOptions {
        label: "I2P starter list",
        timeout: Duration::from_secs(30),
        redirects: 0,
        user_agent: "Weaver",
        https_only: true,
        allow_private_network: false,
    };
    let url = reqwest::Url::parse(url).map_err(|_| Failure::Download)?;
    let response = routed_fetch(
        runtime,
        Consumer::Outbound,
        &url,
        &options,
        |request, _, _| request.header(reqwest::header::ACCEPT_ENCODING, "identity"),
    )
    .await
    .map_err(|_| Failure::Download)?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(Failure::Download);
    }
    read_body(response, MAX_BYTES as u64)
        .await
        .map_err(|_| Failure::Download)
}

async fn verify(list: Vec<u8>, bundle: Vec<u8>) -> Result<String, Failure> {
    // Same embedded or already refreshed roots as updates. Verification
    // runs on the artifact worker and performs no network requests.
    artifact_trust::verify_signed_blob(list.clone(), bundle, signer())
        .await
        .map_err(|_| Failure::Signature)?;
    String::from_utf8(list).map_err(|_| Failure::Encoding)
}

pub async fn fetch(runtime: &ProxyRuntime) -> Result<String, Failure> {
    let list = download(runtime, LIST).await?;
    let bundle = download(runtime, &format!("{LIST}.sigstore.json")).await?;
    verify(list, bundle).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_unsigned_list_never_reaches_the_preview() {
        let signer = signer();
        assert_eq!(signer.github_repository, "scryer-media/weaver");
        assert_eq!(
            signer.github_workflow.as_deref(),
            Some(".github/workflows/i2p-starter-list.yml")
        );
        assert_eq!(signer.github_ref.as_deref(), Some("refs/heads/main"));
        assert_eq!(
            verify(br#"{"version":1}"#.to_vec(), b"{}".to_vec()).await,
            Err(Failure::Signature)
        );
    }
}
