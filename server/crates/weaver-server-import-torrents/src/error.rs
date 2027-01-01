// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

use crate::keys::{ResumeKey, TorrentKey};

/// Why a saved torrent was refused. The cause is the variant; the text is
/// for display, and names neither a tracker nor a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TorrentImportError {
    #[error("{blob} is larger than {limit} bytes")]
    TooLarge { blob: Blob, limit: usize },
    #[error("{blob} is not bencode")]
    NotBencode { blob: Blob },
    #[error("{blob} is not a bencoded dictionary")]
    NotADictionary { blob: Blob },
    #[error("{blob} is nested too deep")]
    TooDeep { blob: Blob },
    #[error("there are too many {0}")]
    TooMany(Bound),
    #[error("{0} is missing")]
    MissingKey(Key),
    #[error("{0} is of the wrong type")]
    WrongType(Key),
    #[error("{0} is not UTF-8 text")]
    NotUtf8(Key),
    #[error("{0} holds a value it cannot have")]
    InvalidValue(Key),
    #[error("the resume data is of another torrent than the torrent file")]
    InfoHashMismatch,
}

/// Which input a fault is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Blob {
    ResumeData,
    Torrent,
    Queue,
}

/// What there was too much of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Bound {
    BencodeTokens,
    ResumeKeys,
    Files,
    Pieces,
    TrackerTiers,
    Trackers,
    UrlSeeds,
    Tags,
    QueuedTorrents,
}

/// A key of either blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Key {
    Resume(ResumeKey),
    Torrent(TorrentKey),
}

impl fmt::Display for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ResumeData => "the resume data",
            Self::Torrent => "the torrent file",
            Self::Queue => "the queue file",
        })
    }
}

impl fmt::Display for Bound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BencodeTokens => "bencode tokens",
            Self::ResumeKeys => "resume keys",
            Self::Files => "files",
            Self::Pieces => "pieces",
            Self::TrackerTiers => "tracker tiers",
            Self::Trackers => "trackers",
            Self::UrlSeeds => "web seeds",
            Self::Tags => "tags",
            Self::QueuedTorrents => "queued torrents",
        })
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Resume(key) => write!(f, "`{}` in the resume data", key.name()),
            Self::Torrent(key) => write!(f, "`{}` in the torrent file", key.name()),
        }
    }
}

impl From<ResumeKey> for Key {
    fn from(key: ResumeKey) -> Self {
        Self::Resume(key)
    }
}

impl From<TorrentKey> for Key {
    fn from(key: TorrentKey) -> Self {
        Self::Torrent(key)
    }
}
