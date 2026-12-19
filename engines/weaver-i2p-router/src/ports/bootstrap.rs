// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The starter files.

use std::io;

use bytes::Bytes;

use super::{BoxFuture, net::Routed};

/// Fetches starter files from the sources the operator accepted.
///
/// - A fetch uses exactly the route [`super::net::RouterNet`] uses: the same
///   exit and proxy chain, with names resolved by the DNS setting of the
///   I2P proxy. It has no other way out.
/// - A redirect to a host the operator did not accept is not followed.
/// - The bytes are untrusted. The HTTPS certificate says which host
///   answered; only the file's own signature, which the router checks, says
///   who made it.
pub trait Bootstrap: Send + Sync + 'static {
    /// The accepted sources, in the operator's order. Empty until the
    /// operator accepts a list.
    fn sources(&self) -> Vec<SourceId>;

    /// Sources that declare one operator, and paths or ports on one HTTPS
    /// host, share one contribution to the starter set. A source that
    /// declares no operator and shares no host is its own.
    fn group(&self, source: SourceId) -> SourceId {
        source
    }

    /// The file at `source`, at most `limit` bytes. Reading stops, and the
    /// fetch fails, at the first byte past it.
    fn fetch(
        &self,
        source: SourceId,
        limit: usize,
    ) -> BoxFuture<'_, Result<Routed<Bytes>, BootstrapError>>;
}

/// Which accepted source: its row in the store. The router never learns a
/// source's URL or path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceId(pub u32);

/// Why a source gave no file.
#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("the source is no longer accepted")]
    UnknownSource,
    #[error("the route is down")]
    RouteDown,
    /// A lookup failure not named below.
    #[error("the source's name did not resolve")]
    Name,
    #[error("the source's name does not exist")]
    NoSuchName,
    #[error("the source's name has no address")]
    NoAddress,
    #[error("the lookup of the source's name timed out")]
    LookupTimedOut,
    /// No answer for the source's name passed the DNSSEC check.
    #[error("the source's name could not be validated")]
    NotValidated,
    /// The name resolved to an address that is not public, or the
    /// request named a host other than the source's.
    #[error("the source's address was refused")]
    AddressRefused,
    #[error("use a source and DNS profile that return addresses on an enabled IP family")]
    AddressFamily,
    #[error("the source could not be reached")]
    Connect(#[source] io::Error),
    #[error("the source's certificate was refused")]
    Certificate,
    #[error("the source answered with status {0}")]
    Status(u16),
    #[error("the source redirected to a host that was not accepted")]
    Redirected,
    #[error("the file is larger than the limit")]
    TooLarge,
    #[error("the file could not be read to its end")]
    Read(#[source] io::Error),
}
