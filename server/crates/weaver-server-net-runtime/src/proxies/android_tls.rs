// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::OnceLock;

use weaver_server_disk::store::{Disk, Location};

static ROOTS: OnceLock<Vec<reqwest::Certificate>> = OnceLock::new();

// The server is a native child. Android's default TrustManager lives in its
// parent JVM, which snapshots the accepted issuers before starting this run.
pub fn load() -> Result<(), Box<dyn std::error::Error>> {
    let file = std::env::var_os("SSL_CERT_FILE").ok_or("missing Android trust store")?;
    let pem = Disk::local().read_blocking(&Location::local(file))?;
    let roots = reqwest::Certificate::from_pem_bundle(&pem)?;
    if roots.is_empty() {
        return Err("empty Android trust store".into());
    }
    ROOTS
        .set(roots)
        .map_err(|_| "Android trust store already loaded".into())
}

pub fn configure(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder.tls_certs_only(ROOTS.get().into_iter().flatten().cloned())
}
