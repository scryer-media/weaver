// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How the script toolchains and their listings are fetched.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use weaver_server_disk::store::{Disk, Location};

use crate::persistence::{Database, StateError};
use crate::proxies::{
    BodyError, Consumer, FetchFailure, FetchFailureKind, FetchOptions, ProxyRuntime, RoutedBody,
    read_bounded_body, routed_fetch,
};
use crate::script_runtimes::{Archive, FetchError, Platform, ScriptRuntimes, Source};

const USER_AGENT: &str = concat!("weaver/", env!("CARGO_PKG_VERSION"));
const LISTING_TIMEOUT: Duration = Duration::from_secs(60);
// How long an archive's answer may take to begin, and its body may stand
// still. The whole of a download has the longer bound: some 70 MB over a
// slow route.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(120);
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const ARCHIVE_TIMEOUT: Duration = Duration::from_secs(2 * 60 * 60);

// Toolchains are offered where the image brings none.
fn in_container() -> bool {
    use weaver_server_base::runtime::environment::{
        DeploymentEnvironment, detect_runtime_environment,
    };
    match detect_runtime_environment().deployment {
        DeploymentEnvironment::Docker | DeploymentEnvironment::Container => true,
        DeploymentEnvironment::Native => false,
    }
}

// The toolchains kept in `data_dir`, which scripts are run with from here on.
// Contacts nobody. Reads the disk and the database, so call it off the
// runtime's threads, inside the runtime.
pub fn open_for_scripts(
    data_dir: &Path,
    db: &Database,
    proxies: Arc<ProxyRuntime>,
) -> Result<ScriptRuntimes, StateError> {
    let runtimes = ScriptRuntimes::open(
        data_dir,
        Platform::current(in_container(), |at| {
            Disk::local()
                .exists_blocking(&Location::local(at))
                .unwrap_or(false)
        }),
        Arc::new(RoutedSource::new(proxies)),
        Arc::new(weaver_server_db::persistence::connection::Database::clone(
            db,
        )),
    )?;
    runtimes.serve_scripts(db);
    Ok(runtimes)
}

// The default outbound route.
pub struct RoutedSource {
    proxies: Arc<ProxyRuntime>,
}

impl RoutedSource {
    pub fn new(proxies: Arc<ProxyRuntime>) -> Self {
        Self { proxies }
    }

    async fn get(
        &self,
        url: &str,
        label: &'static str,
        timeout: Duration,
    ) -> Result<reqwest::Response, FetchError> {
        let url = reqwest::Url::parse(url).map_err(|_| FetchError::Route(FetchFailureKind::Url))?;
        let options = FetchOptions {
            label,
            timeout,
            redirects: 5,
            user_agent: USER_AGENT,
            https_only: true,
            allow_private_network: false,
        };
        let response = routed_fetch(
            &self.proxies,
            Consumer::Outbound,
            &url,
            &options,
            // The bytes hashed are the bytes published.
            |request, _, _| request.header(reqwest::header::ACCEPT_ENCODING, "identity"),
        )
        .await
        .map_err(|FetchFailure { kind, .. }| FetchError::Route(kind))?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(FetchError::Status(response.status().as_u16()));
        }
        Ok(response)
    }
}

#[async_trait]
impl Source for RoutedSource {
    async fn listing(&self, url: &str, limit: u64) -> Result<Vec<u8>, FetchError> {
        let response = self
            .get(url, "script toolchain listing", LISTING_TIMEOUT)
            .await?;
        read_bounded_body(response, limit)
            .await
            .map_err(|error| match error {
                BodyError::TooLarge { limit } => FetchError::TooLarge { limit },
                BodyError::Broken => FetchError::Broken,
            })
    }

    async fn archive(&self, url: &str) -> Result<Box<dyn Archive>, FetchError> {
        let response = tokio::time::timeout(
            ANSWER_TIMEOUT,
            self.get(url, "script toolchain download", ARCHIVE_TIMEOUT),
        )
        .await
        .map_err(|_| FetchError::Stalled)??;
        Ok(Box::new(RoutedArchive {
            route: response.extensions().get::<RoutedBody>().cloned(),
            response,
        }))
    }
}

struct RoutedArchive {
    response: reqwest::Response,
    route: Option<RoutedBody>,
}

#[async_trait]
impl Archive for RoutedArchive {
    fn declared_length(&self) -> Option<u64> {
        self.response.content_length()
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError> {
        let error = match tokio::time::timeout(IDLE_TIMEOUT, self.response.chunk()).await {
            Ok(Ok(chunk)) => return Ok(chunk),
            Ok(Err(_)) => FetchError::Broken,
            Err(_) => FetchError::Stalled,
        };
        if let Some(route) = &self.route {
            route.failed();
        }
        Err(error)
    }
}
