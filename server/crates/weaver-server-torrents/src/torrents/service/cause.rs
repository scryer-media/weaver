// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why an action or an add is refused, and why a torrent is held, by cause.
//! The words are made where they are shown.

use super::NEEDS_DHT;
use super::fault::Shared;
use super::intake::OUTSIDE_SAVE_FOLDERS;
use super::restore::RestoreFault;
use super::trackers::{PRIVATE_TAKES_NO_PEERS, UNKNOWN_TRACKERS, WEB_SEED_SCHEMES};
use weaver_server_base::runtime::panic_trap::Crash;
use weaver_server_disk::store::LocationRefused;
use weaver_server_settings::categories::model::{CompletionParentError, IncompleteFolderError};
use weaver_server_settings::settings::SeedingPolicyFault;
use weaver_server_torrent_store::torrents::metainfo::MetainfoFault;
use weaver_server_torrent_store::torrents::model::{
    MAX_ADDED_WEB_SEED_URL_BYTES, MAX_ADDED_WEB_SEEDS,
};
use weaver_server_torrent_store::torrents::sealed::Unopened;
use weaver_torrent::core::torrent_metainfo::{MAX_TORRENT_FILE_BYTES, MAX_TORRENT_TOKENS};
use weaver_torrent::tracker::redacted_tracker_url;
use weaver_torrent::{TooManyBans, UrlError};

// A tracker as a refusal names it: its scheme, host and port, never the
// passkey its URL may carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownTracker(String);

impl ShownTracker {
    pub fn of(url: &str) -> Self {
        Self(redacted_tracker_url(url))
    }
}

impl std::fmt::Display for ShownTracker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

// Why an action asks what the torrent cannot do.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum InvalidCause {
    #[error("tracker {tracker}: {error}")]
    TrackerUrl {
        tracker: ShownTracker,
        error: UrlError,
    },
    #[error("no tracker {0}")]
    NoTracker(ShownTracker),
    #[error("{0}")]
    TooManyBans(TooManyBans),
    #[error("{}", PRIVATE_TAKES_NO_PEERS)]
    PrivateTakesNoPeers,
    #[error("the torrent's trackers are not changed while it is held: {0}")]
    TrackersHeld(Sealed),
    #[error("the torrent's web seeds are not changed while it is held: {0}")]
    WebSeedsHeld(Sealed),
    #[error("a web seed URL is at most {MAX_ADDED_WEB_SEED_URL_BYTES} bytes")]
    WebSeedTooLong,
    #[error("a torrent holds at most {MAX_ADDED_WEB_SEEDS} web seeds before its metadata is in")]
    TooManyPendingWebSeeds,
    #[error("a torrent may list at most {MAX_ADDED_WEB_SEEDS} web seeds the operator named")]
    TooManyWebSeeds,
    #[error(
        "the torrent's metainfo would pass {MAX_TORRENT_FILE_BYTES} bytes or \
         {MAX_TORRENT_TOKENS} tokens with these web seeds"
    )]
    MetainfoTooLarge,
    #[error("a limit of {0} bytes a second is past the largest, {max}", max = i64::MAX)]
    RateLimit(u64),
    #[error("no category {0}")]
    NoCategory(String),
    #[error("file {index} is out of range: the torrent has {count} files")]
    FileOutOfRange { index: u32, count: usize },
    #[error("{0}")]
    SeedingPolicy(SeedingPolicyFault),
    #[error("the torrent is already stopped")]
    AlreadyStopped,
    #[error("the torrent's files are being checked")]
    BeingChecked,
    #[error("the torrent does not hold every piece it wants")]
    NotSeeding,
    #[error("the torrent is forced to seed")]
    ForcedToSeed,
    #[error("a torrent keeps its name and has no password")]
    KeepsItsName,
    #[error("the location must be an absolute path")]
    RelativeLocation,
    // The location names a share no server can hold.
    #[error("{0}")]
    Place(LocationRefused),
    #[error("the torrent is being removed")]
    BeingRemoved,
    #[error("the torrent's files are not where they were")]
    FilesMissing,
    #[error("the torrent's save folder leads elsewhere than it did; it needs a recheck")]
    FolderChanged,
    #[error("the torrent has no files to move yet")]
    NoFilesToMove,
    #[error("the torrent has no files to rename yet")]
    NoFilesToRename,
    #[error("could not make the torrent's directory: {0}")]
    Directory(Shared<std::io::Error>),
    #[error("the torrent's files were found while it was moved; move it again")]
    FoundWhileMoved,
    #[error("the torrent is in no session to check it")]
    InNoSession,
    #[error("the torrent's files are moving; remove it once the move ends")]
    MovingItsFiles,
    #[cfg(any(test, feature = "test-support"))]
    #[error("{0}")]
    Test(&'static str),
}

impl InvalidCause {
    pub(super) fn tracker(url: &str, error: UrlError) -> Self {
        Self::TrackerUrl {
            tracker: ShownTracker::of(url),
            error,
        }
    }

    pub(super) fn no_tracker(url: &str) -> Self {
        Self::NoTracker(ShownTracker::of(url))
    }

    pub(super) fn directory(error: std::io::Error) -> Self {
        Self::Directory(error.into())
    }
}

// What a change names that the torrent does not hold.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ConflictCause {
    // By the URL as it is shown: without its user name, password, query and
    // fragment.
    #[error("\"{0}\" is not an existing URL")]
    NoSuchWebSeed(String),
    #[cfg(any(test, feature = "test-support"))]
    #[error("{0}")]
    Test(&'static str),
}

// Why the caller may not have a torrent's files where it asks.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ForbiddenCause {
    #[error("{}", OUTSIDE_SAVE_FOLDERS)]
    OutsideSaveFolders,
    #[cfg(any(test, feature = "test-support"))]
    #[error("{0}")]
    Test(&'static str),
}

// Why what an add was given is not one the service takes.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum AddInvalid {
    #[error("not a torrent")]
    NotATorrent,
    #[error("{0}")]
    Metainfo(MetainfoFault),
    // The torrent as its own engine reads it.
    #[error("{0}")]
    Unread(Shared<weaver_server_cross_seed::torrent::Unreadable>),
    // Why its category gives no save folder, as the settings say it.
    #[error("{0}")]
    SaveFolder(CompletionParentError),
    #[error("{0}")]
    IncompleteFolder(IncompleteFolderError),
    // A path names a share no server can hold.
    #[error("{0}")]
    Place(LocationRefused),
    #[error("no category {0}")]
    NoCategory(String),
    #[error("{}", weaver_server_composition::ingest::classify::magnet_too_long())]
    MagnetTooLong,
    #[error("not a magnet: {0}")]
    NotAMagnet(Shared<anyhow::Error>),
    #[cfg(any(test, feature = "test-support"))]
    #[error("{0}")]
    Test(&'static str),
}

// Why no network takes an add.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum NoNetworkCause {
    #[error("{}", NEEDS_DHT)]
    NeedsDht,
    #[cfg(any(test, feature = "test-support"))]
    #[error("{0}")]
    Test(&'static str),
}

#[cfg(any(test, feature = "test-support"))]
macro_rules! told_by_a_test {
    ($($cause:ty),*) => {$(
        impl From<&'static str> for $cause {
            fn from(why: &'static str) -> Self {
                Self::Test(why)
            }
        }
    )*};
}

#[cfg(any(test, feature = "test-support"))]
told_by_a_test!(
    InvalidCause,
    ConflictCause,
    ForbiddenCause,
    AddInvalid,
    NoNetworkCause
);

// Which of a torrent's stored secrets does not decrypt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Secret {
    Metainfo,
    TrackerUrl,
    WebSeedUrl,
}

impl std::fmt::Display for Secret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Metainfo => "its metainfo",
            Self::TrackerUrl => "a tracker URL",
            Self::WebSeedUrl => "a web seed URL",
        })
    }
}

// Why what is stored of a torrent cannot be trusted until a reload.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Sealed {
    #[error("its stored secrets do not decrypt: {0}: {1}")]
    Unopened(Secret, Unopened),
    // A change of its trackers may have been written, or not.
    #[error("{}", UNKNOWN_TRACKERS)]
    UnknownTrackers,
}

// Why a torrent's restore is held.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum RestoreHeld {
    // It is tried again.
    #[error("its restore is held: {0}")]
    Waits(Shared<RestoreFault>),
    // It crashed the daemon.
    #[error("{0}")]
    Crashed(Crash),
    #[error("{0}")]
    Sealed(Sealed),
}

// What stopped a torrent in its session, or kept it from one.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EngineFault {
    // What the session says of it.
    #[error("{0}")]
    Session(weaver_torrent::TorrentFault),
    // The session gave no reason.
    #[error("the session stopped the torrent")]
    Unsaid,
    // The session refused to pause or resume it.
    #[error("{0}")]
    Run(Shared<weaver_torrent::RunFault>),
    #[error("{0}")]
    RestoreHeld(RestoreHeld),
}

// Why a web seed URL the operator names is refused, in qBittorrent's words.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WebSeedUrlRefusal {
    // By the URL without its user name, password, query and fragment.
    #[error("\"{0}\" is not a valid URL")]
    NotAUrl(String),
    #[error("URL scheme must be one of [{}]", WEB_SEED_SCHEMES.map(weaver_server_base::UrlScheme::as_str).join(", "))]
    Scheme,
}

impl From<WebSeedUrlRefusal> for String {
    fn from(refusal: WebSeedUrlRefusal) -> Self {
        refusal.to_string()
    }
}
