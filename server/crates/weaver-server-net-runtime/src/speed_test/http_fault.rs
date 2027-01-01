// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a speed test's own HTTP failed, where the run's failure has no variant
// for it: a client that was not built, a request that was not answered, a
// body that was not read, and a test NZB that lists nothing.

use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::path::{Path, PathBuf};

use tokio_rustls::rustls::pki_types::pem;
use weaver_tunnel::pipe::DialError;

use super::AskedUrl;
use super::failure::SpeedTestFailure;
use super::http::{EXTRA_ROOTS_ENV, NZB_LIMIT};
use crate::proxies::{BridgeFault, Held, UrlRefused};

#[derive(Debug)]
pub enum HttpFault {
    Url(UrlRefused),
    // The leg did not resolve the host, or carry the request.
    Dial(DialError),
    Bridge(BridgeFault),
    Roots(RootsFault),
    Client(reqwest::Error),
    Get {
        url: AskedUrl,
        error: reqwest::Error,
    },
    Post {
        url: AskedUrl,
        error: reqwest::Error,
    },
}

impl HttpFault {
    pub(super) fn get(url: &AskedUrl, error: reqwest::Error) -> Self {
        Self::Get {
            url: url.clone(),
            error: told_of(url, error),
        }
    }

    pub(super) fn post(url: &AskedUrl, error: reqwest::Error) -> Self {
        Self::Post {
            url: url.clone(),
            error: told_of(url, error),
        }
    }
}

// The failure of a request to `url`, which names the URL as it was asked:
// without it when that holds a secret.
fn told_of(url: &AskedUrl, error: reqwest::Error) -> reqwest::Error {
    if url.holds_secret() {
        error.without_url()
    } else {
        error
    }
}

impl Display for HttpFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Url(refused) => refused.fmt(f),
            Self::Dial(error) => error.fmt(f),
            Self::Bridge(fault) => fault.fmt(f),
            Self::Roots(fault) => fault.fmt(f),
            Self::Client(error) => error.fmt(f),
            Self::Get { url, error } => f.write_str(&get_failed(url, error)),
            Self::Post { url, error } => write!(f, "POST {url} failed: {error}"),
        }
    }
}

impl Error for HttpFault {}

impl From<HttpFault> for SpeedTestFailure {
    fn from(fault: HttpFault) -> Self {
        Self::other(fault)
    }
}

// A failed GET, named with the error's whole source chain: the request
// error alone says only "error sending request for url", and the cause, a
// refused connection or a reset, is in its sources. A source whose text the
// message already carries is not repeated.
pub fn get_failed(url: &impl Display, error: &(dyn Error + 'static)) -> String {
    let mut message = format!("GET {url} failed: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !message.contains(&cause_text) {
            message.push_str(": ");
            message.push_str(&cause_text);
        }
        source = cause.source();
    }
    message
}

// Why the file of extra roots, held by its path, was not taken.
#[derive(Debug)]
pub enum RootsFault {
    Unread(PathBuf, std::io::Error),
    NotPem(PathBuf, pem::Error),
    Empty(PathBuf),
    // A certificate no TLS client can anchor on.
    Unusable(PathBuf, tokio_rustls::rustls::Error),
    // One the HTTP client does not take.
    Refused(PathBuf, reqwest::Error),
}

impl RootsFault {
    fn path(&self) -> &Path {
        match self {
            Self::Unread(path, _)
            | Self::NotPem(path, _)
            | Self::Empty(path)
            | Self::Unusable(path, _)
            | Self::Refused(path, _) => path,
        }
    }
}

impl Display for RootsFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{EXTRA_ROOTS_ENV} file {}: ", self.path().display())?;
        match self {
            Self::Unread(_, error) => write!(f, "cannot be read: {error}"),
            Self::NotPem(_, error) => write!(f, "is not readable PEM: {error}"),
            Self::Empty(_) => f.write_str("holds no certificate"),
            Self::Unusable(_, error) => {
                write!(f, "holds a certificate that is not usable: {error}")
            }
            Self::Refused(_, error) => error.fmt(f),
        }
    }
}

impl Error for RootsFault {}

// Why a response's body did not serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CappedFault {
    TooLarge { limit: usize },
    Unread(Held<reqwest::Error>),
    Empty,
}

impl CappedFault {
    // A body that broke off, told of without its URL, which may hold a secret.
    pub fn unread(error: reqwest::Error) -> Self {
        Self::Unread(Held::new(error.without_url()))
    }
}

impl Display for CappedFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { limit } => write!(f, "the body is larger than {limit} bytes"),
            Self::Unread(error) => write!(f, "reading the body failed: {error}"),
            Self::Empty => f.write_str("the response has no body"),
        }
    }
}

impl Error for CappedFault {}

impl From<CappedFault> for SpeedTestFailure {
    fn from(fault: CappedFault) -> Self {
        Self::other(fault)
    }
}

// Why there is no test NZB to run.
#[derive(Debug)]
pub enum TestNzbFault {
    TooLarge,
    Fetch(SpeedTestFailure),
    Body(CappedFault),
    Unreadable(weaver_nzb::NzbError),
    Empty,
}

impl Display for TestNzbFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => write!(f, "the test NZB is larger than {NZB_LIMIT} bytes"),
            Self::Fetch(error) => write!(f, "fetching the test NZB failed: {error}"),
            Self::Body(error) => write!(f, "fetching the test NZB failed: {error}"),
            Self::Unreadable(error) => write!(f, "the test NZB is not readable: {error}"),
            Self::Empty => f.write_str("the test NZB lists no articles"),
        }
    }
}

impl Error for TestNzbFault {}

#[cfg(test)]
mod tests {
    use super::super::progress::ConnectionFault;
    use super::super::providers::{DiscoverFault, FastComPart};
    use super::*;

    #[test]
    fn each_http_fault_keeps_its_released_words() {
        let limit = NZB_LIMIT;
        let cases = [
            (
                SpeedTestFailure::from(CappedFault::TooLarge { limit: 7 }).to_string(),
                "the body is larger than 7 bytes".to_owned(),
            ),
            (
                SpeedTestFailure::from(CappedFault::Empty).to_string(),
                "the response has no body".to_owned(),
            ),
            (
                TestNzbFault::TooLarge.to_string(),
                format!("the test NZB is larger than {limit} bytes"),
            ),
            (
                TestNzbFault::Fetch(SpeedTestFailure::Stopped).to_string(),
                "fetching the test NZB failed: the speed test was stopped".to_owned(),
            ),
            (
                TestNzbFault::Body(CappedFault::TooLarge { limit: 7 }).to_string(),
                "fetching the test NZB failed: the body is larger than 7 bytes".to_owned(),
            ),
            (
                TestNzbFault::Empty.to_string(),
                "the test NZB lists no articles".to_owned(),
            ),
            (
                DiscoverFault::Fetch(FastComPart::Script, SpeedTestFailure::Stopped).to_string(),
                "fetching the fast.com script failed: the speed test was stopped".to_owned(),
            ),
            (
                DiscoverFault::Body(FastComPart::Page, CappedFault::Empty).to_string(),
                "fetching the fast.com page failed: the response has no body".to_owned(),
            ),
            (
                SpeedTestFailure::from(ConnectionFault::Broken).to_string(),
                "connection failed".to_owned(),
            ),
            (
                RootsFault::Empty("roots.pem".into()).to_string(),
                format!("{EXTRA_ROOTS_ENV} file roots.pem: holds no certificate"),
            ),
        ];
        for (said, released) in cases {
            assert_eq!(said, released);
        }
    }
}
