// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! New torrents from files on disk: list the source, lay it out, hash it
//! and write the torrent file (libtorrent `create_torrent`).
//!
//! The steps run apart so that a caller can show the layout before it
//! hashes, and hash where its reads belong: [`list_source`], [`plan`],
//! [`hash`] and [`finish`]. [`create_torrent`] runs them in one call.

pub mod compare;
mod hash;
pub mod listing;
pub mod piece_size;
pub mod plan;
pub mod write;

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;

use bytes::Bytes;

use crate::core::magnet::Magnet;
use crate::core::torrent_metainfo::MAX_TORRENT_FILE_BYTES;
use crate::core::{Id20, Id32, InfoHashes};
use crate::sha1w::{ISha1, ISha256, Sha1, Sha256};
use crate::spawn_utils::BlockingSpawner;
use crate::storage::ReadTurns;

pub use compare::{Sameness, compare};
pub(crate) use hash::MadeHashes;
pub use hash::{HashRun, NoHints, ReadHints, SourceReads, Stop, hash};
pub use listing::{FileAttrs, Listing, SourceFile, list_source};
pub use plan::{Entry, Plan, plan};
pub use write::{Hashes, TorrentMeta, tracker_tiers};

/// The `created by` of a torrent Weaver makes.
pub const CREATED_BY: &str = concat!("Weaver ", env!("CARGO_PKG_VERSION"));

/// Which hashes a new torrent carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TorrentFormat {
    /// SHA-1 piece hashes only (BEP 3).
    V1,
    /// Merkle trees only (BEP 52).
    V2,
    /// Both, over one padded layout, so that v1 and v2 clients share the
    /// swarm.
    #[default]
    Hybrid,
}

/// The format a torrent is made in when none is asked for.
pub const DEFAULT_FORMAT: TorrentFormat = TorrentFormat::Hybrid;

impl TorrentFormat {
    pub fn has_v1(self) -> bool {
        matches!(self, Self::V1 | Self::Hybrid)
    }

    pub fn has_v2(self) -> bool {
        matches!(self, Self::V2 | Self::Hybrid)
    }
}

/// Why a torrent was not made.
#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    #[error("cannot read {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{0} is neither a file nor a folder")]
    NotAFile(PathBuf),
    #[error("the name of {0} is not UTF-8")]
    NotUtf8(PathBuf),
    #[error("the link {0} leads outside the source")]
    LinkOutside(PathBuf),
    #[error("the link {0} leads to a folder above it")]
    LinkLoop(PathBuf),
    #[error("the source holds no files")]
    NoFiles,
    #[error("every file of the source starts with a dot and was left out")]
    AllFiltered,
    #[error("the files of the source are empty")]
    ZeroSize,
    #[error("a piece size of {0} bytes is not allowed for this format")]
    InvalidPieceLength(u32),
    #[error("{0} is both a file and a folder")]
    NameClash(String),
    #[error("too many pieces{}", fits_text(*fits))]
    TooManyPieces { fits: Option<u32> },
    #[error("the torrent file would be too large{}", fits_text(*fits))]
    TooLarge { fits: Option<u32> },
    #[error("the source changed while it was hashed")]
    SourceChanged,
    #[error("hashing was stopped")]
    Stopped,
    #[error("hashing failed: {0}")]
    Hashing(HashingFault),
    #[error("the torrent cannot be loaded: {0}")]
    Unloadable(UnloadableFault),
}

/// Why the source could not be hashed.
#[derive(Debug, thiserror::Error)]
pub enum HashingFault {
    /// The check that makes the hashes failed.
    #[error("{0:#}")]
    Check(anyhow::Error),
    /// The task that ran it did not finish.
    #[error("{0}")]
    Ended(tokio::task::JoinError),
}

/// Why a torrent file cannot be loaded as a client loads it.
#[derive(Debug, thiserror::Error)]
pub enum UnloadableFault {
    #[error("{0:#}")]
    Metainfo(crate::core::Error),
    /// What a session holds of it could not be made.
    #[error("{0:#}")]
    Metadata(anyhow::Error),
    /// Its files are not the ones laid out.
    #[error("the layout loads otherwise")]
    Layout,
    #[error("a file has no source")]
    NoSource,
}

/// What a caller decides on of a [`CreateError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CreateErrorCode {
    SourceUnreadable,
    SourceNotAFile,
    NameNotUtf8,
    LinkOutsideSource,
    LinkLoop,
    NoFiles,
    AllFilesFiltered,
    ZeroSize,
    InvalidPieceSize,
    NameClash,
    TooManyPieces,
    TooLarge,
    SourceChanged,
    Stopped,
    HashingFailed,
    Unloadable,
}

impl CreateErrorCode {
    /// The code as it is written, stable.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SourceUnreadable => "SOURCE_UNREADABLE",
            Self::SourceNotAFile => "SOURCE_NOT_A_FILE",
            Self::NameNotUtf8 => "NAME_NOT_UTF8",
            Self::LinkOutsideSource => "LINK_OUTSIDE_SOURCE",
            Self::LinkLoop => "LINK_LOOP",
            Self::NoFiles => "NO_FILES",
            Self::AllFilesFiltered => "ALL_FILES_FILTERED",
            Self::ZeroSize => "ZERO_SIZE",
            Self::InvalidPieceSize => "INVALID_PIECE_SIZE",
            Self::NameClash => "NAME_CLASH",
            Self::TooManyPieces => "TOO_MANY_PIECES",
            Self::TooLarge => "TORRENT_TOO_LARGE",
            Self::SourceChanged => "SOURCE_CHANGED",
            Self::Stopped => "STOPPED",
            Self::HashingFailed => "HASHING_FAILED",
            Self::Unloadable => "UNLOADABLE",
        }
    }
}

fn fits_text(fits: Option<u32>) -> String {
    match fits {
        Some(fits) => format!("; the smallest piece size that fits is {fits} bytes"),
        None => "; no piece size fits".to_owned(),
    }
}

impl CreateError {
    pub(crate) fn io(path: &Path, source: std::io::Error) -> Self {
        Self::Io {
            path: path.to_path_buf(),
            source,
        }
    }

    /// A stable code for the refusal.
    pub fn code(&self) -> CreateErrorCode {
        match self {
            Self::Io { .. } => CreateErrorCode::SourceUnreadable,
            Self::NotAFile(_) => CreateErrorCode::SourceNotAFile,
            Self::NotUtf8(_) => CreateErrorCode::NameNotUtf8,
            Self::LinkOutside(_) => CreateErrorCode::LinkOutsideSource,
            Self::LinkLoop(_) => CreateErrorCode::LinkLoop,
            Self::NoFiles => CreateErrorCode::NoFiles,
            Self::AllFiltered => CreateErrorCode::AllFilesFiltered,
            Self::ZeroSize => CreateErrorCode::ZeroSize,
            Self::InvalidPieceLength(_) => CreateErrorCode::InvalidPieceSize,
            Self::NameClash(_) => CreateErrorCode::NameClash,
            Self::TooManyPieces { .. } => CreateErrorCode::TooManyPieces,
            Self::TooLarge { .. } => CreateErrorCode::TooLarge,
            Self::SourceChanged => CreateErrorCode::SourceChanged,
            Self::Stopped => CreateErrorCode::Stopped,
            Self::Hashing(_) => CreateErrorCode::HashingFailed,
            Self::Unloadable(_) => CreateErrorCode::Unloadable,
        }
    }

    /// The smallest piece size that fits, for a refusal of too many pieces
    /// or too large a file.
    pub fn fits(&self) -> Option<u32> {
        match self {
            Self::TooManyPieces { fits } | Self::TooLarge { fits } => *fits,
            _ => None,
        }
    }
}

/// A torrent made.
#[derive(Clone, Debug)]
pub struct CreatedTorrent {
    bytes: Bytes,
    info_hashes: InfoHashes,
    name: String,
    trackers: Vec<String>,
    save_path: PathBuf,
}

impl CreatedTorrent {
    /// The torrent file.
    pub fn torrent_bytes(&self) -> Bytes {
        self.bytes.clone()
    }

    pub fn info_hashes(&self) -> InfoHashes {
        self.info_hashes
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The folder the source lies in: where a client that seeds the
    /// source in place saves the torrent.
    pub fn save_path(&self) -> &Path {
        &self.save_path
    }

    /// The magnet link of the torrent, with its trackers.
    pub fn magnet(&self) -> Magnet {
        Magnet::of(
            self.info_hashes,
            Some(self.name.clone()),
            self.trackers.clone(),
        )
    }
}

/// The torrent file of `plan`, its hashes made, and its info hashes taken
/// over the info dict written: SHA-1 for a torrent with v1 hashes, SHA-256
/// for one with v2 hashes, as a client that loads it takes them.
pub fn finish(
    listing: &Listing,
    plan: &Plan,
    meta: &TorrentMeta,
    hashes: &Hashes,
) -> Result<CreatedTorrent, CreateError> {
    let (bytes, info) = write::torrent(plan, meta, hashes);
    let info = &bytes[info];
    let info_hashes = InfoHashes {
        v1: plan.format.has_v1().then(|| {
            let mut sha = Sha1::new();
            sha.update(info);
            Id20::new(sha.finish())
        }),
        v2: plan.format.has_v2().then(|| {
            let mut sha = Sha256::new();
            sha.update(info);
            Id32::new(sha.finish())
        }),
    };
    let bytes = Bytes::from(bytes);
    if bytes.len() > MAX_TORRENT_FILE_BYTES {
        return Err(CreateError::TooLarge { fits: None });
    }
    Ok(CreatedTorrent {
        info_hashes,
        bytes,
        name: plan.name.clone(),
        trackers: meta.trackers.iter().flatten().cloned().collect(),
        save_path: listing.save_path.clone(),
    })
}

/// What [`create_torrent`] makes.
#[derive(Clone, Debug, Default)]
pub struct CreateTorrentOptions {
    pub format: TorrentFormat,
    /// `None` chooses one from the payload's size.
    pub piece_length: Option<u32>,
    pub ignore_dotfiles: bool,
    pub meta: TorrentMeta,
}

/// A torrent of the file or folder at `path`, made in one call on the
/// spawner's blocking threads, its files read as `reads` says.
pub async fn create_torrent(
    reads: SourceReads,
    path: &Path,
    options: CreateTorrentOptions,
    spawner: &BlockingSpawner,
) -> Result<CreatedTorrent, CreateError> {
    let progress = AtomicU64::new(0);
    let stop = Stop::new();
    let run = HashRun {
        threads: spawner.check_threads(),
        reads,
        read_turns: ReadTurns::private(),
        progress: &progress,
        stop: &stop,
        hints: &NoHints,
    };
    spawner
        .block_in_place_with_semaphore(|| {
            let listing = list_source(path, options.ignore_dotfiles)?;
            let plan = plan(&listing, options.format, options.piece_length)?;
            let hashes = hash(&listing, &plan, &run)?;
            finish(&listing, &plan, &options.meta, &hashes)
        })
        .await
}
