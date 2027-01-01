// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::time::Duration;

use weaver_server_disk::store::{Disk, Location};
use weaver_tunnel::bridge::Bridge;
use weaver_tunnel::pipe::{DialError, Dialer};

use super::AskedUrl;
use super::failure::{Cause, SpeedTestFailure};
pub use super::http_fault::{CappedFault, HttpFault, RootsFault, TestNzbFault, get_failed};
use super::progress::{LegRecorder, StreamProvider};
use crate::proxies::{AdmitError, Admitted, admit, pinned, start_bridge, through_bridge};

// The test NZB may be no larger than this.
pub const NZB_LIMIT: usize = 16 * 1024 * 1024;
// Same-host redirects a speed-test GET follows.
const REDIRECT_LIMIT: usize = 3;
// Names a PEM file of root certificates a speed test trusts beside the
// platform's: the way an operator whose traffic passes a TLS-intercepting
// proxy adds that proxy's root. Read each time a speed-test client is built.
pub const EXTRA_ROOTS_ENV: &str = "WEAVER_SPEED_TEST_EXTRA_ROOTS";

// One leg of the tested route, as an HTTP fetch sees it.
#[derive(Clone)]
pub struct HttpLeg {
    pub stage: Arc<dyn Dialer>,
}

#[derive(Clone, Default)]
pub struct HttpOptions {
    pub allow_private_network: bool,
    // Trust only these roots; only tests set it. Empty uses the platform's
    // and any named by `EXTRA_ROOTS_ENV`.
    pub roots: Vec<Vec<u8>>,
}

// A response whose body is still to be read, with the bridge that carries it.
pub struct RoutedResponse {
    pub response: reqwest::Response,
    pub bridge: Arc<Bridge>,
}

impl RoutedResponse {
    pub async fn close(self) {
        drop(self.response);
        self.bridge.revoke().await;
    }
}

// GET `url` once through one leg.
pub async fn routed_get(
    leg: &HttpLeg,
    url: impl Into<AskedUrl>,
    options: &HttpOptions,
) -> Result<RoutedResponse, SpeedTestFailure> {
    let url = url.into();
    let client = RoutedClient::connect(leg, url.url(), options, None)
        .await
        .map_err(|(_, error)| error)?;
    match client.get(url).await {
        Ok(response) => Ok(RoutedResponse {
            response,
            bridge: client.bridge,
        }),
        Err(error) => {
            client.bridge.revoke().await;
            Err(error)
        }
    }
}

// A client whose GETs all go through one leg, over one bridge that stays up
// until the client is closed.
pub struct RoutedClient {
    client: reqwest::Client,
    host: String,
    pub bridge: Arc<Bridge>,
    pub provider: Arc<StreamProvider>,
}

impl RoutedClient {
    // Set up the way every routed fetch is: resolve on the leg, apply the
    // egress block rules unless private destinations are allowed, pin the
    // checked addresses, and point reqwest at the leg's bridge.
    pub async fn connect(
        leg: &HttpLeg,
        url: &reqwest::Url,
        options: &HttpOptions,
        recorder: Option<LegRecorder>,
    ) -> Result<Self, (Option<Arc<StreamProvider>>, SpeedTestFailure)> {
        let provider = StreamProvider::new(leg.stage.clone(), recorder);
        let admitted = admit(provider.as_ref(), url, options.allow_private_network)
            .await
            .map_err(|error| {
                let host = url
                    .host_str()
                    .unwrap_or_default()
                    .trim_matches(['[', ']'])
                    .to_owned();
                let failure = match error {
                    AdmitError::Url(refused) => HttpFault::Url(refused).into(),
                    // The local resolver found nothing for the host.
                    AdmitError::Resolve(DialError::Destination(error)) => {
                        SpeedTestFailure::Unresolved {
                            host,
                            reason: Some(Cause::new(error)),
                        }
                    }
                    AdmitError::Resolve(error) => HttpFault::Dial(error).into(),
                    AdmitError::Empty => SpeedTestFailure::Unresolved { host, reason: None },
                    AdmitError::Private => SpeedTestFailure::AddressNotAllowed { host },
                };
                (None, failure)
            })?;
        let bridge = start_bridge(provider.clone())
            .map_err(|fault| (Some(provider.clone()), HttpFault::Bridge(fault).into()))?;
        match Self::build(&bridge, &admitted, options) {
            Ok(client) => Ok(Self {
                client,
                host: admitted.host,
                bridge,
                provider,
            }),
            Err(error) => {
                bridge.revoke().await;
                Err((Some(provider), error.into()))
            }
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the client rides the leg's bridge"
    )]
    fn build(
        bridge: &Bridge,
        admitted: &Admitted,
        options: &HttpOptions,
    ) -> Result<reqwest::Client, HttpFault> {
        let same_host = admitted.host.clone();
        let mut builder = reqwest::Client::builder()
            .user_agent(concat!("weaver/", env!("CARGO_PKG_VERSION")))
            .read_timeout(Duration::from_secs(30))
            // Ask for the body as stored: a compressed transfer would count
            // decoded bytes, not the bytes the route carried.
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                if attempt.previous().len() > REDIRECT_LIMIT {
                    return attempt.error("too many redirects");
                }
                let url = attempt.url();
                if weaver_server_base::UrlScheme::of(url.scheme())
                    == weaver_server_base::UrlScheme::Http
                    && attempt.previous().iter().any(|previous| {
                        weaver_server_base::UrlScheme::of(previous.scheme())
                            == weaver_server_base::UrlScheme::Https
                    })
                {
                    return attempt.error("HTTPS speed-test redirects must remain HTTPS");
                }
                if weaver_server_base::UrlScheme::of(url.scheme()).is_http()
                    && url.host_str().map(|h| h.trim_matches(['[', ']']))
                        == Some(same_host.as_str())
                {
                    attempt.follow()
                } else {
                    attempt.stop()
                }
            }));
        builder = through_bridge(builder, bridge).map_err(HttpFault::Bridge)?;
        if !options.roots.is_empty() {
            let roots = options
                .roots
                .iter()
                .map(|der| reqwest::Certificate::from_der(der))
                .collect::<Result<Vec<_>, _>>()
                .map_err(HttpFault::Client)?;
            builder = builder.tls_certs_only(roots);
        } else {
            #[cfg(target_os = "android")]
            {
                builder = crate::proxies::android_tls::configure(builder);
            }
            let extra = extra_roots(std::env::var_os(EXTRA_ROOTS_ENV).as_deref())
                .map_err(HttpFault::Roots)?;
            if !extra.is_empty() {
                builder = builder.tls_certs_merge(extra);
            }
        }
        pinned(builder, &admitted.host, admitted.port, &admitted.addresses)
            .build()
            .map_err(HttpFault::Client)
    }

    // One GET, refused unless it answers with a success status.
    pub async fn get(
        &self,
        url: impl Into<AskedUrl>,
    ) -> Result<reqwest::Response, SpeedTestFailure> {
        let url = url.into();
        let response = self
            .client
            .get(url.url().clone())
            .send()
            .await
            .map_err(|error| {
                if weaver_nntp::tls::is_tls_error(&error) {
                    SpeedTestFailure::TlsVerification {
                        host: self.host.clone(),
                    }
                } else {
                    HttpFault::get(&url, error).into()
                }
            })?;
        if !response.status().is_success() {
            return Err(SpeedTestFailure::answered(&url, response.status()));
        }
        Ok(response)
    }

    // One POST of `body`, refused unless it answers with a success status.
    pub async fn post(
        &self,
        url: impl Into<AskedUrl>,
        body: bytes::Bytes,
    ) -> Result<reqwest::Response, SpeedTestFailure> {
        let url = url.into();
        let response = self
            .client
            .post(url.url().clone())
            .body(body)
            .send()
            .await
            .map_err(|error| {
                if weaver_nntp::tls::is_tls_error(&error) {
                    SpeedTestFailure::TlsVerification {
                        host: self.host.clone(),
                    }
                } else {
                    HttpFault::post(&url, error).into()
                }
            })?;
        if !response.status().is_success() {
            return Err(SpeedTestFailure::answered(&url, response.status()));
        }
        Ok(response)
    }

    pub async fn close(self) {
        drop(self.client);
        self.bridge.revoke().await;
    }
}

// The roots the PEM file at `path` holds, each checked to be a certificate a
// TLS client can anchor on. No path trusts the platform's roots alone; a path
// that cannot be read, or holds no certificate or a broken one, is refused.
pub fn extra_roots(
    path: Option<&std::ffi::OsStr>,
) -> Result<Vec<reqwest::Certificate>, RootsFault> {
    use tokio_rustls::rustls::RootCertStore;
    use tokio_rustls::rustls::pki_types::CertificateDer;
    use tokio_rustls::rustls::pki_types::pem::PemObject;

    let Some(path) = path.filter(|path| !path.is_empty()) else {
        return Ok(Vec::new());
    };
    let shown = || std::path::PathBuf::from(path);
    let pem = Disk::local()
        .read_blocking(&Location::local(path))
        .map_err(|error| RootsFault::Unread(shown(), error.into()))?;
    let ders = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| RootsFault::NotPem(shown(), error))?;
    if ders.is_empty() {
        return Err(RootsFault::Empty(shown()));
    }
    let mut store = RootCertStore::empty();
    ders.iter()
        .map(|der| {
            store
                .add(der.clone())
                .map_err(|error| RootsFault::Unusable(shown(), error))?;
            reqwest::Certificate::from_der(der).map_err(|error| RootsFault::Refused(shown(), error))
        })
        .collect()
}

// Read a small body whole, refusing one larger than `limit`.
pub async fn read_capped(mut routed: RoutedResponse, limit: usize) -> Result<Vec<u8>, CappedFault> {
    if routed
        .response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        routed.close().await;
        return Err(CappedFault::TooLarge { limit });
    }
    let mut body = Vec::new();
    loop {
        match routed.response.chunk().await {
            Ok(Some(chunk)) => {
                if body.len() + chunk.len() > limit {
                    routed.close().await;
                    return Err(CappedFault::TooLarge { limit });
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(error) => {
                routed.close().await;
                return Err(CappedFault::unread(error));
            }
        }
    }
    routed.close().await;
    Ok(body)
}

// One article of the test NZB.
#[derive(Debug, Clone)]
pub struct TestArticle {
    pub message_id: String,
    pub groups: Arc<[String]>,
    pub bytes: u32,
}

// Fetch and parse the test NZB through one leg. Nothing is persisted.
pub async fn fetch_test_nzb(
    leg: &HttpLeg,
    url: impl Into<AskedUrl>,
    options: &HttpOptions,
) -> Result<Vec<TestArticle>, TestNzbFault> {
    let routed = routed_get(leg, url, options)
        .await
        .map_err(TestNzbFault::Fetch)?;
    let body = read_capped(routed, NZB_LIMIT)
        .await
        .map_err(TestNzbFault::Body)?;
    parse_test_nzb(&body)
}

// The articles of a test NZB, read the same way whether it was fetched or
// uploaded.
pub(crate) fn parse_test_nzb(body: &[u8]) -> Result<Vec<TestArticle>, TestNzbFault> {
    let nzb = weaver_nzb::parse_nzb(body).map_err(TestNzbFault::Unreadable)?;
    let articles: Vec<TestArticle> = nzb
        .files
        .into_iter()
        .flat_map(|file| {
            let groups: Arc<[String]> = file.groups.into();
            file.segments.into_iter().map(move |segment| TestArticle {
                message_id: segment.message_id().to_string(),
                groups: groups.clone(),
                bytes: segment.bytes,
            })
        })
        .collect();
    if articles.is_empty() {
        return Err(TestNzbFault::Empty);
    }
    Ok(articles)
}
