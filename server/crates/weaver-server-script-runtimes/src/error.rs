// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use weaver_server_db::persistence::StateError;
use weaver_server_net_runtime::proxies::FetchFailureKind;

use crate::model::{Line, Version};

// Why a request came to nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FetchError {
    #[error("the request did not get through on the default outbound route ({})", route_cause(*.0))]
    Route(FetchFailureKind),
    #[error("the download host answered HTTP {0}")]
    Status(u16),
    #[error("the answer is larger than {limit} bytes")]
    TooLarge { limit: u64 },
    #[error("the answer broke off")]
    Broken,
    // Nothing more came for longer than a transfer may stand still.
    #[error("the transfer stood still")]
    Stalled,
}

fn route_cause(kind: FetchFailureKind) -> &'static str {
    match kind {
        FetchFailureKind::NoRoute => "no route carried it",
        FetchFailureKind::RoutesChanging => "the routes are changing",
        FetchFailureKind::Resolve => "the host name did not resolve",
        FetchFailureKind::AddressRefused => "the host's address is not allowed",
        FetchFailureKind::Tls => "the host's certificate failed verification",
        FetchFailureKind::TimedOut => "it timed out",
        FetchFailureKind::Refused => "the host refused the connection",
        FetchFailureKind::Connection => "the connection failed",
        FetchFailureKind::Url => "the address may not be used",
        FetchFailureKind::Redirect => "it was redirected where it may not go",
        FetchFailureKind::I2pHostOffI2p => "the host is on I2P, which the route does not reach",
        FetchFailureKind::OtherHostOnI2p => "the route reaches only I2P hosts",
        FetchFailureKind::HttpsOnI2p => "an I2P host is reached over http, not https",
    }
}

// Why a publisher's listing named no version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ListingError {
    #[error("the version listing could not be fetched: {0}")]
    Fetch(#[from] FetchError),
    #[error("the version listing is not in a form Weaver reads")]
    Malformed,
    #[error("the version listing is of format {0}, which Weaver does not read")]
    UnknownFormat(u32),
    #[error("the version listing has no stable version for this machine")]
    NoRelease,
    #[error("the version listing has no stable {0} for this machine")]
    LineNotListed(Line),
}

// What an archive holds that is not unpacked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ArchiveFault {
    #[error("a path outside its folder")]
    PathEscapes,
    #[error("a link that leaves its folder")]
    LinkEscapes,
    #[error("an entry that is no file, folder or link")]
    EntryKind,
    #[error("the same path twice")]
    DuplicatePath,
    #[error("too many entries")]
    TooManyEntries,
    #[error("more data than a toolchain may unpack to")]
    TooLarge,
    #[error("no interpreter where one belongs")]
    NoInterpreter,
}

// Why an install failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InstallError {
    #[error(transparent)]
    Listing(#[from] ListingError),
    #[error(transparent)]
    Fetch(#[from] FetchError),
    #[error("the archive is {received} bytes, not the {expected} it should be")]
    LengthMismatch { expected: u64, received: u64 },
    #[error("the archive does not match its published SHA-256")]
    HashMismatch,
    #[error("the archive is refused: it holds {0}")]
    ArchiveUnsafe(ArchiveFault),
    #[error("the archive could not be read")]
    ArchiveUnreadable,
    #[error("the data folder could not be written: {0}")]
    Disk(io::ErrorKind),
}

impl InstallError {
    pub(crate) fn disk(error: io::Error) -> Self {
        Self::Disk(error.kind())
    }
}

// Why a request of the operator's was not taken.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeRefusal {
    #[error("toolchains are installed on Linux only")]
    Unsupported,
    #[error("toolchains are installed only when Weaver runs in a container")]
    NotInContainer,
    #[error("there is no build for this machine")]
    Unavailable,
    #[error("an install or a removal is running")]
    Busy,
    #[error("it is installed already")]
    AlreadyInstalled,
    #[error("it is not installed")]
    NotInstalled,
    #[error("version {0} is not one the last check reported")]
    NotReported(Version),
    #[error("line {0} is not one the last listing offered")]
    LineNotOffered(Line),
    #[error("the data folder could not be written: {0}")]
    Disk(io::ErrorKind),
    #[error(transparent)]
    Storage(#[from] StateError),
}
