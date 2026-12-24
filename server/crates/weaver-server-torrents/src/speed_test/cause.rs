// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a speed test cannot be run as asked, and why one that started failed.
// A cause met in another component is kept in that component's words.

use weaver_torrent::core::Error as MetainfoError;

use super::model::{MAX_DURATION, MAX_UPLOAD_BYTES};
use super::service::SpeedTestError;
use super::torrent::{P2pOutcome, PeerUpload};
use super::torrent_net::PeerFault;
use crate::SchedulerError;
use crate::proxies::{BodyError, FetchFailure, RouteError};
use crate::torrents::leg_fault::LegFault;
use crate::torrents::sessions::{BlocklistFault, SessionError};
use std::sync::Arc;
use weaver_tunnel::pipe::DialError;

/// Why an address is not a URL.
pub type UrlError = <reqwest::Url as std::str::FromStr>::Err;

/// Why a request cannot be run as given.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RunInvalid {
    #[error("run {0} holds no uploaded NZB")]
    NoHeldNzb(u32),
    #[error("no bandwidth provider is called {0}")]
    UnknownProvider(String),
    #[error("server {0} does not exist")]
    UnknownServer(u32),
    /// The server's connection count.
    #[error("a Usenet run uses 1 to {0} connections on this server")]
    Connections(u16),
    #[error("no leg that is up gets a connection; raise the connection count")]
    NoLegConnection,
    #[error("a torrent run measures for 1 to {} seconds", MAX_DURATION.as_secs())]
    TorrentDuration,
    #[error("a Usenet run measures for 1 to {} seconds", MAX_DURATION.as_secs())]
    UsenetDuration,
    #[error("a custom bandwidth URL must use https")]
    CustomUrl,
    #[error("a test NZB URL must use http or https")]
    NzbUrl,
    #[error("an upload sends 1 to {} bytes", MAX_UPLOAD_BYTES)]
    UploadSize,
    #[error("proxy runtime unavailable")]
    NoProxyRuntime,
    /// The route's overrides do not apply to it.
    #[error("{0}")]
    Overrides(String),
    #[error("{0}")]
    Route(RouteError),
    /// The drafted leg did not open.
    #[error("{0}")]
    Leg(String),
    #[error("{0}")]
    Endpoints(String),
    #[error("{0}")]
    NzbSource(String),
    #[error("{0}")]
    ServerList(ServerListFault),
}

impl From<RunInvalid> for String {
    fn from(invalid: RunInvalid) -> Self {
        invalid.to_string()
    }
}

/// Why a provider's server list was not read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServerListFault {
    #[error("{0}")]
    Url(UrlError),
    #[error("fetching the server list failed: {0}")]
    Fetch(String),
    #[error("{0}")]
    Read(String),
    #[error("{0}")]
    Parse(String),
}

// Why fast.com named no server to pull from.
#[derive(Debug, thiserror::Error)]
pub(super) enum FastComFault {
    #[error("{0}")]
    Url(UrlError),
    #[error("{0}")]
    Discover(String),
}

// Why the live pool cannot lend a server's connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum LeaseRefusal {
    #[error("its health tracker has it out of service")]
    OutOfService,
    #[error("it has {configured} connections, fewer than the {planned} the run planned")]
    TooFewConnections { configured: usize, planned: u16 },
}

// Why a run that started failed, where its failure has no variant of its
// own on the wire.
#[derive(Debug, thiserror::Error)]
pub(super) enum RunFault {
    // The leg under test did not open.
    #[error("{0}")]
    Leg(String),
    #[error("{0}")]
    Nzb(String),
    #[error("{0}")]
    ServerList(ServerListFault),
    #[error("{provider} lists no server {server}")]
    NoSuchServer {
        provider: &'static str,
        server: String,
    },
    #[error("no {0} server answered")]
    NoServerAnswered(&'static str),
    #[error("{0}")]
    Endpoints(String),
    #[error("{0}")]
    FastCom(FastComFault),
    #[error("the bandwidth run has no URL")]
    NoUrl,
    #[error("{0}")]
    Path(PathFault),
    #[error("{0}")]
    Torrent(TestTorrentFault),
    #[error("could not pause downloads: {0}")]
    NotPaused(SchedulerError),
    #[error("the run has nothing to measure")]
    NothingToMeasure,
    #[error("{0}")]
    NoRuntime(SpeedTestError),
    #[error("no peer sent a piece")]
    NoPiece,
}

// Why the test torrent's path did not open.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PathFault {
    // The route under test did not hand over its leg.
    #[error("{0}")]
    Route(String),
    // The leg's bridge did not start.
    #[error("{0}")]
    Bridge(String),
    #[error("{0}")]
    Leg(LegFault),
    #[error("{0}")]
    NoRuntime(SpeedTestError),
}

// Why the listing or the torrent file was not fetched.
#[derive(Debug, thiserror::Error)]
pub(crate) enum GetFault {
    #[error("{0}")]
    RouteDown(SessionError),
    #[error("GET {0} timed out")]
    TimedOut(reqwest::Url),
    #[error("GET {0} failed: the path did not carry it")]
    NotCarried(reqwest::Url),
    // The request was handed over and failed before its response: by the
    // path or the destination, which this path cannot tell apart.
    #[error("GET {url} failed: {cause}")]
    Cut { url: reqwest::Url, cause: String },
    #[error("GET {url} failed: {cause}")]
    Dial {
        url: reqwest::Url,
        cause: Arc<DialError>,
    },
    #[error("GET {url} failed: {cause}")]
    Destination {
        url: reqwest::Url,
        cause: FetchFailure,
    },
    // A response the fetch does not go on from.
    #[error("GET {url} failed: {cause}")]
    Answered { url: reqwest::Url, cause: String },
    #[error("GET {url} answered {status}")]
    Status {
        url: reqwest::Url,
        status: reqwest::StatusCode,
    },
    #[error("reading {url} failed: {cause}")]
    Unread { url: reqwest::Url, cause: BodyError },
}

// Why there is no test torrent to join.
#[derive(Debug, thiserror::Error)]
pub(crate) enum TestTorrentFault {
    #[error("stopped")]
    Stopped,
    #[error("{0}")]
    Get(GetFault),
    #[error("{0} lists no netinst torrent")]
    NoneListed(reqwest::Url),
    #[error("{0}")]
    Url(UrlError),
    #[error("{name} is not a torrent: {cause}")]
    NotATorrent { name: String, cause: MetainfoError },
}

impl From<GetFault> for TestTorrentFault {
    fn from(fault: GetFault) -> Self {
        Self::Get(fault)
    }
}

// Why the test torrent's session did not run it.
#[derive(Debug, thiserror::Error)]
pub(crate) enum JoinFault {
    #[error("{0}")]
    Directory(std::io::Error),
    #[error("{0}")]
    Blocklist(BlocklistFault),
    #[error("{0:#}")]
    Session(anyhow::Error),
    #[error("the torrent was not added")]
    NotAdded,
    #[error("{0:#}")]
    Add(anyhow::Error),
}

impl From<BlocklistFault> for JoinFault {
    fn from(fault: BlocklistFault) -> Self {
        Self::Blocklist(fault)
    }
}

// Why a step of the test torrent failed. What its trackers said names their
// URLs, so those words are made in the report alone.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum StepFault {
    // The session announces no port.
    #[error("this path cannot take peer connections")]
    NotInbound,
    #[error("no peer connected in: not connectable")]
    NoneConnected,
    #[error("the torrent names no tracker")]
    NoTracker,
    #[error("no tracker answered")]
    NoAnswer,
    #[error("the tracker returned no peer to dial")]
    NoPeer,
    // What each peer dialled failed with.
    #[error("{}", .0.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    Peers(Vec<PeerFault>),
    #[error("no peer sent the piece")]
    NoPiece,
}

impl StepFault {
    pub(super) fn told(&self) -> P2pOutcome {
        P2pOutcome::Failed(self.to_string())
    }
}

// Why nothing was served to the swarm's leechers.
#[derive(Debug, thiserror::Error)]
pub(super) enum ServeFault {
    #[error("no piece arrived to serve")]
    NothingHeld,
    #[error("the torrent is not running")]
    NotRunning,
    #[error("{0}")]
    Join(JoinFault),
    // The held pieces were not taken.
    #[error("{0:#}")]
    NotReady(anyhow::Error),
    #[error("the test torrent did not run")]
    NotRun,
}

impl ServeFault {
    pub(super) fn told(&self) -> PeerUpload {
        PeerUpload::Failed(self.to_string())
    }
}
