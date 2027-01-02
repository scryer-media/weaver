// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::OnceLock;

use weaver_server_disk::store::{Disk, DiskError, Location};

static ROOTS: OnceLock<Vec<reqwest::Certificate>> = OnceLock::new();

/// Why the trust store the app handed over was not taken.
#[derive(Debug)]
pub enum TrustStoreFault {
    Missing,
    Unread(DiskError),
    Certificate(reqwest::Error),
    Empty,
    AlreadyLoaded,
}

impl std::fmt::Display for TrustStoreFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => f.write_str("missing Android trust store"),
            Self::Unread(error) => write!(f, "{error}"),
            Self::Certificate(error) => write!(f, "{error}"),
            Self::Empty => f.write_str("empty Android trust store"),
            Self::AlreadyLoaded => f.write_str("Android trust store already loaded"),
        }
    }
}

impl std::error::Error for TrustStoreFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unread(error) => error.source(),
            Self::Certificate(error) => error.source(),
            Self::Missing | Self::Empty | Self::AlreadyLoaded => None,
        }
    }
}

// The server is a native child. Android's default TrustManager lives in its
// parent JVM, which snapshots the accepted issuers before starting this run.
pub fn load() -> Result<(), TrustStoreFault> {
    let file = std::env::var_os("SSL_CERT_FILE").ok_or(TrustStoreFault::Missing)?;
    let pem = Disk::local()
        .read_blocking(&Location::local(file))
        .map_err(TrustStoreFault::Unread)?;
    let roots =
        reqwest::Certificate::from_pem_bundle(&pem).map_err(TrustStoreFault::Certificate)?;
    if roots.is_empty() {
        return Err(TrustStoreFault::Empty);
    }
    ROOTS.set(roots).map_err(|_| TrustStoreFault::AlreadyLoaded)
}

pub fn configure(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder.tls_certs_only(ROOTS.get().into_iter().flatten().cloned())
}
