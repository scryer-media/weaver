// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::AddEnded;
use crate::torrent_state::RunFault;

/// Why [`crate::Session::add_torrent`] did not add a torrent.
///
/// A cause that holds an error keeps it whole, with what was being done
/// when it came ([`Self::cause`]); its words are that error's, down its
/// chain. None names more of a URL than its scheme, host and port.
#[derive(Debug, thiserror::Error)]
pub enum AddFault {
    /// The session ended the add, or did not begin it, for another's.
    #[error("{0}")]
    Ended(AddEnded),
    #[error("{0:#}")]
    Magnet(anyhow::Error),
    /// A torrent file's link, by its scheme, host and port, of a scheme the
    /// session does not fetch.
    #[error("unsupported URL {0}. Supporting magnet:, http:, and https")]
    UnsupportedUrl(String),
    /// A torrent file did not come from its link.
    #[error("{0:#}")]
    Download(anyhow::Error),
    /// A torrent file's link answered with no torrent file.
    #[error("GET {link} returned {status}")]
    DownloadStatus {
        link: String,
        status: reqwest::StatusCode,
    },
    #[error("torrent at {link} is larger than {limit} bytes")]
    DownloadTooLarge { link: String, limit: usize },
    /// The torrent file does not read as one.
    #[error("{0:#}")]
    Metainfo(anyhow::Error),
    /// The torrent file, or the metadata peers gave for a magnet, reads but
    /// describes no torrent that can be added.
    #[error("{0:#}")]
    Metadata(anyhow::Error),
    #[error("path traversal in torrent name detected")]
    NameLeavesFolder,
    /// A nameless torrent has no file to name its folder after.
    #[error("can't determine longest filename")]
    NoFolderName,
    /// A magnet with nowhere to look for peers.
    #[error("no known way to resolve peers (no DHT, no trackers, no initial_peers, no listener)")]
    NoPeerSource,
    /// Every way of finding a magnet's peers ended with no metadata.
    #[error("input address stream exhausted, no way to discover torrent metainfo")]
    PeersEnded,
    /// The add's [`crate::MetadataHook`] refused it, with its own error.
    #[error("{0:#}")]
    Hook(anyhow::Error),
    #[error("only_files and only_files_regex are mutually exclusive")]
    FilesNamedTwice,
    #[error("filename regex is incorrect: {0}")]
    FileRegex(regex::Error),
    #[error("none of the filenames match the given regex")]
    NoFileMatches,
    #[error("file id {0} is out of range")]
    FileOutOfRange(usize),
    #[error("file_priorities and only_files are mutually exclusive")]
    LevelsAndFiles,
    #[error("file_priorities has {levels} levels, but the torrent has {files} files")]
    LevelCount { levels: usize, files: usize },
    /// The checkpoint is not one of this torrent's pieces.
    #[error("{0:#}")]
    Checkpoint(anyhow::Error),
    #[error("{0:#}")]
    PiecePriorities(anyhow::Error),
    #[error("you can't provide both output_folder and sub_folder")]
    FolderNamedTwice,
    /// The certificate in an SSL torrent's metadata cannot be used.
    #[error("{0:#}")]
    SslCertificate(anyhow::Error),
    /// The identity given for an SSL torrent cannot be used.
    #[error("{0:#}")]
    SslIdentity(anyhow::Error),
    /// The session's saved state did not take the torrent.
    #[error("{0:#}")]
    Persistence(anyhow::Error),
    /// The session's workers are gone.
    #[error("{0}")]
    SessionClosed(tokio::sync::AcquireError),
    /// The storage did not open the torrent's files.
    #[error("{0:#}")]
    Storage(anyhow::Error),
    #[error("error starting torrent: {0}")]
    Start(RunFault),
}

impl AddFault {
    /// The error behind it, of the storage, the link, the metadata or the
    /// hook, where there is one.
    pub fn cause(&self) -> Option<&anyhow::Error> {
        match self {
            Self::Magnet(error)
            | Self::Download(error)
            | Self::Metainfo(error)
            | Self::Metadata(error)
            | Self::Hook(error)
            | Self::Checkpoint(error)
            | Self::PiecePriorities(error)
            | Self::SslCertificate(error)
            | Self::SslIdentity(error)
            | Self::Persistence(error)
            | Self::Storage(error) => Some(error),
            Self::Start(fault) => fault.cause(),
            Self::Ended(_)
            | Self::UnsupportedUrl(_)
            | Self::DownloadStatus { .. }
            | Self::DownloadTooLarge { .. }
            | Self::NameLeavesFolder
            | Self::NoFolderName
            | Self::NoPeerSource
            | Self::PeersEnded
            | Self::FilesNamedTwice
            | Self::FileRegex(_)
            | Self::NoFileMatches
            | Self::FileOutOfRange(_)
            | Self::LevelsAndFiles
            | Self::LevelCount { .. }
            | Self::FolderNamedTwice
            | Self::SessionClosed(_) => None,
        }
    }

    // A hook answers with an error of the embedder's own; one that ends the
    // add for another's, as the session does, is that end.
    pub(super) fn of_hook(error: anyhow::Error) -> Self {
        match error.downcast::<AddEnded>() {
            Ok(ended) => Self::Ended(ended),
            Err(error) => Self::Hook(error),
        }
    }
}

impl From<AddEnded> for AddFault {
    fn from(ended: AddEnded) -> Self {
        Self::Ended(ended)
    }
}
