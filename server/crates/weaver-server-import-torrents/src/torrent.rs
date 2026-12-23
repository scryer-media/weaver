// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What one saved torrent comes to.

use std::fmt;

use crate::keys::ResumeKey;
use crate::tracker_url::TrackerUrl;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedTorrent {
    pub info_hash_v1: Option<[u8; 20]>,
    pub info_hash_v2: Option<[u8; 32]>,
    pub metadata: Metadata,
    /// The info dictionary's private flag. None without an info dictionary.
    pub private: Option<bool>,
    /// The name set in qBittorrent, when one was.
    pub name: Option<String>,
    /// Where the content was when the torrent was saved: the download path
    /// while unfinished with one, the save path otherwise.
    pub current_path: String,
    /// The save path set on the torrent. None when `auto_managed`.
    pub save_path: Option<String>,
    /// The path for the unfinished torrent. None when `auto_managed`.
    pub download_path: Option<String>,
    /// Automatic torrent management: its paths follow its category.
    pub auto_managed: bool,
    pub content_layout: ContentLayout,
    pub category: Option<String>,
    pub tags: Vec<String>,
    pub state: TorrentState,
    pub sequential: bool,
    pub first_last_piece_priority: bool,
    pub super_seeding: bool,
    pub ratio_limit: ShareLimit<Ratio>,
    /// In minutes.
    pub seeding_time_limit: ShareLimit<u64>,
    /// In minutes.
    pub inactive_seeding_time_limit: ShareLimit<u64>,
    pub share_limit_action: ShareLimitAction,
    pub share_limits_mode: ShareLimitsMode,
    /// Bytes per second. None is unlimited.
    pub upload_limit: Option<u64>,
    /// Bytes per second. None is unlimited.
    pub download_limit: Option<u64>,
    /// For the operator's view, never for an announce, as the four after it.
    pub total_uploaded: u64,
    pub total_downloaded: u64,
    /// In seconds.
    pub active_time: u64,
    /// In seconds.
    pub seeding_time: u64,
    /// Unix seconds.
    pub added_time: Option<i64>,
    /// Unix seconds.
    pub completed_time: Option<i64>,
    /// The resume data says every piece is held. A claim, not a check.
    pub have_all: bool,
    pub piece_count: Option<u32>,
    /// By file index, as `renamed_files`: that of libtorrent, which in a v2
    /// torrent also counts the padding after a file that ends inside a piece.
    /// Empty when every file has the normal priority.
    pub file_priorities: Vec<FilePriority>,
    /// Where a file is under `current_path` when that is not
    /// where the info dictionary puts it. Shorter than the file list when no
    /// later file was renamed.
    /// [`read_disk_name`](crate::read_disk_name) takes off what qBittorrent
    /// adds to a name on disk.
    pub renamed_files: Vec<Option<String>>,
    /// The hashes of a v2 torrent's files, in the order of its file tree and
    /// without padding. Empty for a v1 torrent and without metadata.
    pub file_hashes: Vec<FileHashes>,
    /// The tiers that hold a tracker, in order.
    pub trackers: Vec<Vec<TrackerUrl>>,
    pub url_seeds: Vec<TrackerUrl>,
    /// Every top-level resume key left out, in the order written.
    pub skipped: Vec<SkippedKey>,
}

/// The name qBittorrent saves a torrent under and queues it by: its v1
/// info-hash, or the start of its v2 one when it has no other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TorrentId(pub [u8; 20]);

/// The hashes a file of a v2 torrent is checked with. Those of pieces add up
/// to the root, and the root is from the info dictionary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileHashes {
    /// An empty file or a link.
    Empty,
    /// The root is the hash of the only piece.
    OnePiece { root: [u8; 32] },
    Pieces {
        root: [u8; 32],
        pieces: Vec<[u8; 32]>,
    },
    /// The resume data does not hold the hash of every piece.
    Missing { root: [u8; 32] },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Metadata {
    /// The info dictionary was read and is the one the resume data names.
    Present,
    /// A magnet that never got its metadata.
    Missing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TorrentState {
    /// Paused by the operator.
    Stopped,
    /// Started, and queued or running as the queue limits have it.
    Running,
    /// Started outside the queue limits ("Force start").
    ForcedRunning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ContentLayout {
    Original,
    Subfolder,
    NoSubfolder,
    /// A layout of another version.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShareLimit<T> {
    /// The category's limit, or the global one.
    UseGlobal,
    Unlimited,
    Value(T),
}

/// A share ratio to three decimals, as qBittorrent saves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ratio {
    pub thousandths: u64,
}

/// What reaching a share limit does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShareLimitAction {
    /// The category's action, or the global one.
    UseGlobal,
    Stop,
    Remove,
    RemoveWithContent,
    EnableSuperSeeding,
    /// An action of another version.
    Unknown,
}

/// Which of the share limits set have to be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShareLimitsMode {
    /// The category's mode, or the global one.
    UseGlobal,
    Any,
    All,
    /// A mode of another version.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FilePriority {
    DoNotDownload,
    Normal,
    High,
    Maximum,
    Unknown(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedKey {
    pub key: SkippedName,
    pub reason: SkipReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkippedName {
    Known(ResumeKey),
    Other(UnknownName),
}

/// The name of a key no supported version writes. It is whatever the file
/// holds, so `Debug` leaves the text out.
#[derive(Clone, PartialEq, Eq)]
pub struct UnknownName(pub(crate) String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkipReason {
    /// Peers come from the torrent's own trackers, never from saved data.
    PeerList,
    /// What was held and checked. Weaver checks the files itself.
    PieceState,
    /// Counts and times that are stale once the client stops.
    TransientStatistic,
    /// A setting or text with no field here.
    NoField,
    /// Its value is of another type than the key has. The field has the value
    /// it has without the key.
    WrongType,
    /// A name no supported version writes.
    UnknownKey,
}

impl ImportedTorrent {
    /// None only for a description without either info-hash.
    pub fn id(&self) -> Option<TorrentId> {
        let truncated = |v2: [u8; 32]| v2.first_chunk().copied();
        self.info_hash_v1
            .or_else(|| self.info_hash_v2.and_then(truncated))
            .map(TorrentId)
    }
}

impl fmt::Display for TorrentId {
    /// The forty digits qBittorrent names its files by.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl TorrentId {
    pub(crate) fn from_hex(text: &[u8]) -> Option<Self> {
        let (digits, rest) = text.as_chunks::<2>();
        let digits = <&[[u8; 2]; 20]>::try_from(digits).ok()?;
        if !rest.is_empty() {
            return None;
        }
        let mut id = [0; 20];
        for (byte, &[high, low]) in id.iter_mut().zip(digits) {
            *byte = (hex_digit(high)? << 4) | hex_digit(low)?;
        }
        Some(Self(id))
    }
}

fn hex_digit(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        b'A'..=b'F' => Some(digit - b'A' + 10),
        _ => None,
    }
}

impl ContentLayout {
    // The names of `TorrentContentLayout` (torrentcontentlayout.h:42), written
    // at bencoderesumedatastorage.cpp:584 and read at :335.
    pub(crate) fn from_stored(name: &str) -> Self {
        match name {
            "Original" => Self::Original,
            "Subfolder" => Self::Subfolder,
            "NoSubfolder" => Self::NoSubfolder,
            _ => Self::Unknown,
        }
    }
}

impl ShareLimitAction {
    // The names of `ShareLimitAction` (sharelimits.h:51), written at
    // bencoderesumedatastorage.cpp:577 and read at :317.
    pub(crate) fn from_stored(name: &str) -> Self {
        match name {
            "Default" => Self::UseGlobal,
            "Stop" => Self::Stop,
            "Remove" => Self::Remove,
            "RemoveWithContent" => Self::RemoveWithContent,
            "EnableSuperSeeding" => Self::EnableSuperSeeding,
            _ => Self::Unknown,
        }
    }
}

impl ShareLimitsMode {
    // The names of `ShareLimitsMode` (sharelimits.h), read at
    // bencoderesumedatastorage.cpp:316.
    pub(crate) fn from_stored(name: &str) -> Self {
        match name {
            "Default" => Self::UseGlobal,
            "MatchAny" => Self::Any,
            "MatchAll" => Self::All,
            _ => Self::Unknown,
        }
    }
}

impl FilePriority {
    // The values of `DownloadPriority` (downloadpriority.h:33), which go to
    // libtorrent as they are (lttypecast.h:43); 4 is libtorrent's own default
    // (download_priority.hpp:24).
    pub(crate) fn from_stored(priority: i64) -> Self {
        match priority {
            0 => Self::DoNotDownload,
            1 | 4 => Self::Normal,
            6 => Self::High,
            7 => Self::Maximum,
            other => Self::Unknown(other),
        }
    }
}

impl ShareLimit<Ratio> {
    // Thousandths of `DEFAULT_RATIO_LIMIT` and `NO_RATIO_LIMIT`
    // (sharelimits.h:36). Any other negative limit is never reached
    // (sessionimpl.cpp:2528).
    pub(crate) fn from_stored_ratio(thousandths: i64) -> Self {
        match (thousandths, u64::try_from(thousandths)) {
            (-2000, _) => Self::UseGlobal,
            (_, Ok(thousandths)) => Self::Value(Ratio { thousandths }),
            (_, Err(_)) => Self::Unlimited,
        }
    }
}

impl ShareLimit<u64> {
    // `DEFAULT_SEEDING_TIME_LIMIT` and `NO_SEEDING_TIME_LIMIT`
    // (sharelimits.h:39). Any other negative limit is never reached
    // (sessionimpl.cpp:2534, :2540).
    pub(crate) fn from_stored_minutes(minutes: i64) -> Self {
        match (minutes, u64::try_from(minutes)) {
            (-2, _) => Self::UseGlobal,
            (_, Ok(minutes)) => Self::Value(minutes),
            (_, Err(_)) => Self::Unlimited,
        }
    }
}

impl UnknownName {
    /// The key as the file has it.
    pub fn text(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for UnknownName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UnknownName({} bytes)", self.0.len())
    }
}
