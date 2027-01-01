// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent fetched from a URL, on the route the torrent itself will take.
//! The fetch is the one every routed fetch makes; what is this fetch's own is
//! the cookie a client hands over for the site, sent to that site alone, and
//! the client it asks as: the one the torrent will name itself as.

use std::time::Duration;

use crate::proxies::{
    BodyError, Consumer, FetchFailure, FetchOptions, I2pAddressFault, ProxyRuntime, TorrentScope,
    read_body, routed_fetch,
};
use crate::torrents::sessions::RouteFailure;
use weaver_server_settings::torrents::identity::ClientIdentity;

const FETCH_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_REDIRECTS: usize = 10;

/// Why a URL gave no torrent. No text of it names more of the URL than its
/// scheme, host and port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TorrentFetchError {
    /// The torrent's route is down: nothing was asked.
    RouteDown(RouteFailure),
    /// The URL and the torrent's route do not go together: nothing was asked,
    /// and its host was named to no one.
    Address(I2pAddressFault),
    /// The URL is of a scheme that is not fetched.
    Scheme,
    /// The request was not carried to an answer.
    Fetch(FetchFailure),
    /// The answer was no success.
    Status(reqwest::StatusCode),
    /// The body is larger than a .torrent may be.
    TooLarge(BodyError),
    /// The body broke off.
    Broken(BodyError),
    /// The body is empty.
    Empty,
}

impl std::fmt::Display for TorrentFetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RouteDown(failure) => write!(f, "route down: {}", failure.message()),
            Self::Address(I2pAddressFault::HostOffI2p) => f.write_str(
                "the torrent's route does not end at an I2P proxy, and the URL names an I2P host",
            ),
            Self::Address(I2pAddressFault::OtherHostOnI2p) => f.write_str(
                "the torrent's route ends at an I2P proxy, and the URL names no I2P host",
            ),
            Self::Address(I2pAddressFault::HttpsOnI2p) => {
                f.write_str("an I2P host is reached over http, not https")
            }
            Self::Scheme => f.write_str("URL must use http or https"),
            Self::Fetch(failure) => failure.fmt(f),
            Self::Status(status) => write!(f, "HTTP {status}"),
            Self::TooLarge(error) | Self::Broken(error) => error.fmt(f),
            Self::Empty => f.write_str("empty response body"),
        }
    }
}

impl std::error::Error for TorrentFetchError {}

impl TorrentFetchError {
    /// Whether the fetch ended for its route or its dial, with nothing sent.
    pub fn never_left(&self) -> bool {
        match self {
            Self::RouteDown(_)
            | Self::Address(I2pAddressFault::HostOffI2p | I2pAddressFault::OtherHostOnI2p) => true,
            Self::Fetch(failure) => failure.never_left(),
            Self::Address(I2pAddressFault::HttpsOnI2p)
            | Self::Scheme
            | Self::Status(_)
            | Self::TooLarge(_)
            | Self::Broken(_)
            | Self::Empty => false,
        }
    }

    /// Why the URL, or one it redirected to, and the route do not go
    /// together, when that is why there is no torrent.
    pub fn address_fault(&self) -> Option<I2pAddressFault> {
        match self {
            Self::Address(fault) => Some(*fault),
            Self::Fetch(failure) => failure.kind.address_fault(),
            Self::RouteDown(_)
            | Self::Scheme
            | Self::Status(_)
            | Self::TooLarge(_)
            | Self::Broken(_)
            | Self::Empty => None,
        }
    }
}

/// The bytes at `url`, fetched on the torrent route of `scope` as `client`,
/// with `cookie` sent to the host named, and only to it, when one is given;
/// a fetch begun over https never sends it over http.
/// A body is bounded as a .torrent file is
/// ([`weaver_torrent::MAX_TORRENT_FILE_BYTES`]).
pub async fn fetch_torrent_url(
    runtime: &ProxyRuntime,
    scope: TorrentScope,
    url: &reqwest::Url,
    cookie: Option<&str>,
    client: ClientIdentity,
) -> Result<Vec<u8>, TorrentFetchError> {
    if !weaver_server_base::UrlScheme::of(url.scheme()).is_http() {
        return Err(TorrentFetchError::Scheme);
    }
    let options = FetchOptions {
        label: "torrent",
        timeout: FETCH_TIMEOUT,
        redirects: MAX_REDIRECTS,
        user_agent: client.user_agent(),
        https_only: false,
        allow_private_network: runtime.allow_private_network(),
    };
    let cookie = cookie.map(str::trim).filter(|cookie| !cookie.is_empty());
    let response = routed_fetch(
        runtime,
        Consumer::Torrent(scope),
        url,
        &options,
        |request, current, _| match cookie {
            Some(cookie) if sends_cookie(url, current) => {
                request.header(reqwest::header::COOKIE, cookie)
            }
            _ => request,
        },
    )
    .await
    .map_err(TorrentFetchError::Fetch)?;
    if !response.status().is_success() {
        return Err(TorrentFetchError::Status(response.status()));
    }
    let limit = weaver_torrent::MAX_TORRENT_FILE_BYTES as u64;
    let bytes = read_body(response, limit)
        .await
        .map_err(|error| match error {
            BodyError::TooLarge { .. } => TorrentFetchError::TooLarge(error),
            BodyError::Broken => TorrentFetchError::Broken(error),
        })?;
    if bytes.is_empty() {
        return Err(TorrentFetchError::Empty);
    }
    Ok(bytes)
}

// Whether a fetch that began at `first` sends the cookie on to `current`:
// to the host it named, on any port, as a browser or Qt scopes a cookie,
// and never over http once it began over https.
pub fn sends_cookie(first: &reqwest::Url, current: &reqwest::Url) -> bool {
    current.host_str() == first.host_str()
        && !(weaver_server_base::UrlScheme::of(first.scheme())
            == weaver_server_base::UrlScheme::Https
            && weaver_server_base::UrlScheme::of(current.scheme())
                == weaver_server_base::UrlScheme::Http)
}
