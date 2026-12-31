// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Downloads the newest signed starter list, or address book, and its
//! signature through the outbound route. What it answers is not verified
//! yet.

use crate::proxies::i2p_list::{BookForm, Failure, MAX_BOOK_BYTES, MAX_BOOK_FILE_BYTES, Release};
use crate::proxies::{
    Consumer, FetchFailureKind, FetchOptions, ProxyRuntime, read_body, routed_fetch,
};
use reqwest::{Response, StatusCode, Url};
use std::time::Duration;
use weaver_server_db::persistence::i2p::{MAX_BUNDLE_BYTES, MAX_LIST_BYTES};

const RELEASES: &str = "https://github.com/scryer-media/i2p-datasets/releases";
const LIST: &str = "i2p-starter-list.json";
// An address book's files, the one to have first.
const BOOKS: [(BookForm, &str, usize); 2] = [
    (
        BookForm::Zstd,
        "i2p-address-book.json.zst",
        MAX_BOOK_FILE_BYTES,
    ),
    (BookForm::Json, "i2p-address-book.json", MAX_BOOK_BYTES),
];

/// A release as downloaded, before its signature is checked.
#[derive(Clone)]
pub(super) struct Fetched {
    pub(super) release: Release,
    pub(super) list: Vec<u8>,
    pub(super) bundle: Vec<u8>,
}

/// An address book as downloaded, before its signature is checked.
#[derive(Clone)]
pub(super) struct FetchedBook {
    pub(super) release: Release,
    pub(super) form: BookForm,
    pub(super) file: Vec<u8>,
    pub(super) bundle: Vec<u8>,
}

fn unanswered(kind: FetchFailureKind) -> Failure {
    match kind {
        // Every URL asked first is a fixed https one, so a URL refused here
        // is one the host redirected to.
        FetchFailureKind::Url
        | FetchFailureKind::Redirect
        | FetchFailureKind::I2pHostOffI2p
        | FetchFailureKind::OtherHostOnI2p
        | FetchFailureKind::HttpsOnI2p => Failure::Status,
        FetchFailureKind::NoRoute
        | FetchFailureKind::RoutesChanging
        | FetchFailureKind::Resolve
        | FetchFailureKind::AddressRefused
        | FetchFailureKind::Tls
        | FetchFailureKind::TimedOut
        | FetchFailureKind::Refused
        | FetchFailureKind::Connection => Failure::Unreachable,
    }
}

fn answered(status: StatusCode) -> Result<(), Failure> {
    match status {
        StatusCode::OK => Ok(()),
        StatusCode::NOT_FOUND => Err(Failure::NotPublished),
        _ => Err(Failure::Status),
    }
}

// The release the latest-release page led to. With no release it leads to
// the list of releases instead. The whole address is compared, so another
// host, a port, credentials, a query or a fragment is refused.
fn latest(status: StatusCode, url: &Url) -> Result<Release, Failure> {
    let rest = url.as_str().strip_prefix(RELEASES);
    if rest == Some("") {
        return Err(Failure::NotPublished);
    }
    answered(status)?;
    rest.and_then(|rest| rest.strip_prefix("/tag/"))
        .and_then(Release::from_tag)
        .ok_or(Failure::Status)
}

async fn get(runtime: &ProxyRuntime, url: &str, redirects: usize) -> Result<Response, Failure> {
    let options = FetchOptions {
        label: "I2P lists",
        timeout: Duration::from_secs(30),
        redirects,
        user_agent: "Weaver",
        https_only: true,
        allow_private_network: false,
    };
    let url = Url::parse(url).map_err(|_| Failure::Status)?;
    routed_fetch(
        runtime,
        Consumer::Outbound,
        &url,
        &options,
        |request, _, _| request.header(reqwest::header::ACCEPT_ENCODING, "identity"),
    )
    .await
    .map_err(|failure| unanswered(failure.kind))
}

async fn download(runtime: &ProxyRuntime, url: &str, limit: usize) -> Result<Vec<u8>, Failure> {
    // GitHub redirects a release's files to the host that stores them.
    let response = get(runtime, url, 3).await?;
    answered(response.status())?;
    read_body(response, limit as u64)
        .await
        .map_err(|_| Failure::Unreachable)
}

// The newest release. The redirect to its page names it; the page is not
// read.
async fn newest(runtime: &ProxyRuntime) -> Result<Release, Failure> {
    let page = get(runtime, &format!("{RELEASES}/latest"), 1).await?;
    latest(page.status(), page.url())
}

// A file of `release` and its signature bundle.
async fn signed_file(
    runtime: &ProxyRuntime,
    release: Release,
    file: &str,
    limit: usize,
) -> Result<(Vec<u8>, Vec<u8>), Failure> {
    let url = format!("{RELEASES}/download/{}/{file}", release.tag());
    let bytes = download(runtime, &url, limit).await?;
    let bundle = download(runtime, &format!("{url}.sigstore.json"), MAX_BUNDLE_BYTES).await?;
    Ok((bytes, bundle))
}

/// The newest release's list and signature bundle, unless it is `in_use`
/// already: then no file is downloaded.
pub(super) async fn newer(
    runtime: &ProxyRuntime,
    in_use: Release,
) -> Result<Option<Fetched>, Failure> {
    let release = newest(runtime).await?;
    if release == in_use {
        return Ok(None);
    }
    let (list, bundle) = signed_file(runtime, release, LIST, MAX_LIST_BYTES).await?;
    Ok(Some(Fetched {
        release,
        list,
        bundle,
    }))
}

/// The newest release's address book in the first form that release has,
/// unless it is `held` already: then no file is downloaded.
pub(super) async fn newer_book(
    runtime: &ProxyRuntime,
    held: Option<Release>,
) -> Result<Option<FetchedBook>, Failure> {
    let release = newest(runtime).await?;
    if Some(release) == held {
        return Ok(None);
    }
    for (form, name, limit) in BOOKS {
        match signed_file(runtime, release, name, limit).await {
            Ok((file, bundle)) => {
                return Ok(Some(FetchedBook {
                    release,
                    form,
                    file,
                    bundle,
                }));
            }
            Err(Failure::NotPublished) => {}
            Err(failure) => return Err(failure),
        }
    }
    Err(Failure::NotPublished)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_file_is_not_reported_as_another_status() {
        assert_eq!(answered(StatusCode::OK), Ok(()));
        assert_eq!(answered(StatusCode::NOT_FOUND), Err(Failure::NotPublished));
        for status in [
            StatusCode::NO_CONTENT,
            StatusCode::GONE,
            StatusCode::FORBIDDEN,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            assert_eq!(answered(status), Err(Failure::Status), "{status}");
        }
    }

    #[test]
    fn only_a_release_page_of_the_lists_repository_names_a_release() {
        let read = |status, url: &str| latest(status, &Url::parse(url).unwrap());
        let page = "https://github.com/scryer-media/i2p-datasets/releases/tag/v2";
        assert_eq!(
            read(StatusCode::OK, page),
            Ok(Release::from_tag("v2").unwrap())
        );
        assert_eq!(
            read(StatusCode::NOT_FOUND, page),
            Err(Failure::NotPublished)
        );
        assert_eq!(read(StatusCode::BAD_GATEWAY, page), Err(Failure::Status));
        assert_eq!(read(StatusCode::OK, RELEASES), Err(Failure::NotPublished));
        for url in [
            "http://github.com/scryer-media/i2p-datasets/releases/tag/v2",
            "https://github.com:8443/scryer-media/i2p-datasets/releases/tag/v2",
            "https://github.com.example/scryer-media/i2p-datasets/releases/tag/v2",
            "https://user@github.com/scryer-media/i2p-datasets/releases/tag/v2",
            "https://github.com/scryer-media/i2p-datasets/releases/tag/v2?x=1",
            "https://github.com/scryer-media/i2p-datasets/releases/tag/v2#x",
            "https://github.com/scryer-media/i2p-datasets/releases/tag/v2/",
            "https://github.com/scryer-media/i2p-datasets/releases/tag/v02",
            "https://github.com/scryer-media/i2p-datasets/releases/tag/latest",
            "https://github.com/scryer-media/i2p-datasets/releases/latest",
            "https://github.com/scryer-media/weaver/releases/tag/v2",
            "https://github.com/login",
        ] {
            assert_eq!(read(StatusCode::OK, url), Err(Failure::Status), "{url}");
        }
    }

    #[test]
    fn a_refused_redirect_is_an_answer_and_a_failed_route_is_not() {
        for kind in [
            FetchFailureKind::Url,
            FetchFailureKind::Redirect,
            FetchFailureKind::I2pHostOffI2p,
            FetchFailureKind::OtherHostOnI2p,
            FetchFailureKind::HttpsOnI2p,
        ] {
            assert_eq!(unanswered(kind), Failure::Status);
        }
        for kind in [
            FetchFailureKind::NoRoute,
            FetchFailureKind::Resolve,
            FetchFailureKind::Tls,
            FetchFailureKind::TimedOut,
            FetchFailureKind::Connection,
        ] {
            assert_eq!(unanswered(kind), Failure::Unreachable);
        }
    }
}
