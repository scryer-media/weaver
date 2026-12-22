// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Cow;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use weaver_server_base::jobs::ids::JobId;
use weaver_server_settings::settings::SeedingPolicy;
pub use weaver_torrent::FilePriority;
use weaver_torrent::{NamedBy, tracker::redacted_tracker_url};
use weaver_tunnel::resolution::record::ResolvedBy;

// A hash a torrent is known by. A hybrid torrent has both, and a torrent
// sharing either is a duplicate of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Infohash {
    V1([u8; 20]),
    V2([u8; 32]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentSource {
    Magnet,
    Metainfo,
}

impl TorrentSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Magnet => "magnet",
            Self::Metainfo => "metainfo",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "magnet" => Some(Self::Magnet),
            "metainfo" => Some(Self::Metainfo),
            _ => None,
        }
    }
}

pub use weaver_server_settings::settings::model::ContentLayout;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentState {
    Queued,
    // In a session, starting from what was saved, before it runs or checks
    // (qBittorrent's checkingResumeData).
    CheckingResumeData,
    FetchingMetadata,
    CheckingFiles,
    Downloading,
    Stalled,
    Seeding,
    Paused,
    // Finished seeding, or stopped by its seeding policy.
    Stopped,
    // Its directory is on the way to another, where it goes on.
    Moving,
    // An SSL torrent with no certificate from its tracker rule: it connects
    // to no peer and announces nowhere.
    NeedsCertificate,
    // Held stopped, its pieces kept: not one of the files its pieces are in
    // was there when it was loaded, as when the drive they are on is not
    // mounted yet. A start, a recheck or a move looks again.
    FilesMissing,
}

impl TorrentState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::CheckingResumeData => "checking_resume_data",
            Self::FetchingMetadata => "fetching_metadata",
            Self::CheckingFiles => "checking_files",
            Self::Downloading => "downloading",
            Self::Stalled => "stalled",
            Self::Seeding => "seeding",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
            Self::Moving => "moving",
            Self::NeedsCertificate => "needs_certificate",
            Self::FilesMissing => "files_missing",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "queued" => Some(Self::Queued),
            "checking_resume_data" => Some(Self::CheckingResumeData),
            "fetching_metadata" => Some(Self::FetchingMetadata),
            "checking_files" => Some(Self::CheckingFiles),
            "downloading" => Some(Self::Downloading),
            "stalled" => Some(Self::Stalled),
            "seeding" => Some(Self::Seeding),
            "paused" => Some(Self::Paused),
            "stopped" => Some(Self::Stopped),
            "moving" => Some(Self::Moving),
            "needs_certificate" => Some(Self::NeedsCertificate),
            "files_missing" => Some(Self::FilesMissing),
            _ => None,
        }
    }
}

// What the operator asked of a torrent, which is all of its state that is
// kept: the state consumers read is projected from it, the session and what
// holds the torrent back, each time it is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentIntent {
    Resumed,
    Paused,
    // Stopped by its seeding goal, or by a refusal found while unpacking,
    // until the operator resumes it.
    Stopped,
}

impl TorrentIntent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Resumed => "resumed",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "resumed" => Some(Self::Resumed),
            "paused" => Some(Self::Paused),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

/// What a torrent's kept state says: what the operator asked of it, or that
/// a wind-down to the downloads alone stopped it. The second is stopped like
/// any other, and resumes by itself when torrents are turned on again. Or it
/// was made of the part of its files another torrent has, and what it does
/// next waits on the first check of them. Each is kept in the same column as
/// the intent, so it needs no column of its own, and any intent written
/// later, as the operator's pause or resume, writes it away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptIntent {
    Intent(TorrentIntent),
    WoundDown,
    /// Paused until every piece was checked: it resumes by itself when
    /// little enough is left to fetch, and is left paused otherwise.
    AwaitingCheck,
}

impl KeptIntent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Intent(intent) => intent.as_str(),
            Self::WoundDown => "wound_down",
            Self::AwaitingCheck => "awaiting_check",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "wound_down" => Some(Self::WoundDown),
            "awaiting_check" => Some(Self::AwaitingCheck),
            _ => TorrentIntent::parse(value).map(Self::Intent),
        }
    }

    /// The intent it is: stopped, for one a wind-down stopped, and paused,
    /// for one that waits on its check.
    pub const fn intent(self) -> TorrentIntent {
        match self {
            Self::Intent(intent) => intent,
            Self::WoundDown => TorrentIntent::Stopped,
            Self::AwaitingCheck => TorrentIntent::Paused,
        }
    }
}

/// How a torrent's job ends, as its history row stores the status: complete,
/// failed when its store could not write, or cancelled by a removal before
/// it completed. Its unpacking never sets it. History reads each back as the
/// jobs model's stored status (`job_status_from_persisted_str`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryEnd {
    Complete,
    Failed,
    Cancelled,
}

impl HistoryEnd {
    #[cfg(any(test, feature = "test-support"))]
    pub const ALL: [Self; 3] = [Self::Complete, Self::Failed, Self::Cancelled];

    // The history status it is written as.
    pub const fn status(self) -> weaver_server_jobs::jobs::model::HistoryStatus {
        use weaver_server_jobs::jobs::model::HistoryStatus;
        match self {
            Self::Complete => HistoryStatus::Complete,
            Self::Failed => HistoryStatus::Failed,
            Self::Cancelled => HistoryStatus::Cancelled,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.status().as_str()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|end| end.as_str() == value)
    }
}

/// How a torrent's unpacking came out. It is the unpacking's own: the
/// torrent's state, history, events and counters never read it, and what
/// it made is only listed beside the torrent's files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnpackResult {
    /// Everything it would deliver was placed beside the torrent's files.
    Whole,
    /// Some of it was placed; the reason says what is short.
    Part,
    /// Nothing usable was delivered; the reason says why.
    Failed,
    /// The unpacking refused the torrent's files before it ended.
    Refused,
}

impl UnpackResult {
    const ALL: [Self; 4] = [Self::Whole, Self::Part, Self::Failed, Self::Refused];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Whole => "whole",
            Self::Part => "part",
            Self::Failed => "failed",
            Self::Refused => "refused",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|result| result.as_str() == value)
    }
}

/// Why a torrent's unpacking came out short, as a code: one per unpacking,
/// beside its reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnpackCause {
    /// The unpacking refused the torrent's files before it ended.
    Refused,
    /// It delivered no usable file whole.
    NothingDelivered,
    /// What it made was not all placed beside the torrent's files.
    NotPlaced,
    /// It delivered in part.
    DeliveredInPart,
    /// The policy removed files it made.
    UnwantedRemoved,
    /// A file the policy would remove could not be removed.
    UnwantedNotRemoved,
}

impl UnpackCause {
    pub const ALL: [Self; 6] = [
        Self::Refused,
        Self::NothingDelivered,
        Self::NotPlaced,
        Self::DeliveredInPart,
        Self::UnwantedRemoved,
        Self::UnwantedNotRemoved,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::NothingDelivered => "nothing_delivered",
            Self::NotPlaced => "not_placed",
            Self::DeliveredInPart => "delivered_in_part",
            Self::UnwantedRemoved => "unwanted_removed",
            Self::UnwantedNotRemoved => "unwanted_not_removed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|cause| cause.as_str() == value)
    }
}

/// A file a torrent's unpacking placed beside the torrent's own: its name
/// under the directory they are in, and its length on disk. It is listed
/// after the torrent's files and is none of them: no piece, no peer and no
/// progress of the torrent's covers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnpackedFile {
    pub name: String,
    pub length: u64,
}

/// The most bytes of an unpacking's reason a row keeps: a reason that
/// names many files is cut at a character boundary.
pub const UNPACK_WHY_MAX: usize = 4096;

/// A torrent's unpacking, over: how it came out and why, when it is short.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UnpackEnd {
    pub result: UnpackResult,
    pub why: Option<String>,
    /// Why it is short, as a code; none when whole, and for a row written
    /// before the code was kept.
    pub cause: Option<UnpackCause>,
}

impl UnpackEnd {
    pub fn whole() -> Self {
        Self {
            result: UnpackResult::Whole,
            why: None,
            cause: None,
        }
    }

    pub fn refused(why: String) -> Self {
        Self::said(UnpackResult::Refused, UnpackCause::Refused, why)
    }

    /// Short for `why`, by `cause`: in part when it placed any file, failed
    /// otherwise.
    pub fn short(placed_any: bool, cause: UnpackCause, why: String) -> Self {
        let result = if placed_any {
            UnpackResult::Part
        } else {
            UnpackResult::Failed
        };
        Self::said(result, cause, why)
    }

    fn said(result: UnpackResult, cause: UnpackCause, mut why: String) -> Self {
        if why.len() > UNPACK_WHY_MAX {
            let mut cut = UNPACK_WHY_MAX;
            while !why.is_char_boundary(cut) {
                cut -= 1;
            }
            why.truncate(cut);
        }
        Self {
            result,
            why: Some(why),
            cause: Some(cause),
        }
    }
}

/// What was already on disk where a torrent's files go, before Weaver wrote
/// any of them: a deletion of the torrent's files never removes these. Files
/// are named as the metainfo names them; folders are relative to the
/// directory the files sit in, `""` for that directory itself. Kept on the
/// torrent's row, and gone with it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Adopted {
    /// Every file was there, as in seed mode: `files` stays empty.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all_files: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dirs: Vec<String>,
}

impl Adopted {
    pub fn is_empty(&self) -> bool {
        !self.all_files && self.files.is_empty() && self.dirs.is_empty()
    }
}

/// How a torrent's files were made from another torrent's. Its code is what
/// the table keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkKind {
    /// Files of their own that share blocks until one is written.
    Cloned,
    /// The source's very files under other names.
    HardLinked,
    /// Hard links, or files listed in place, once; copied since by a move:
    /// files of their own.
    Copied,
    /// The source's very files, listed where they are.
    InPlace,
}

impl LinkKind {
    pub const ALL: [Self; 4] = [Self::Cloned, Self::HardLinked, Self::Copied, Self::InPlace];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Cloned => "cloned",
            Self::HardLinked => "hard_linked",
            Self::Copied => "copied",
            Self::InPlace => "in_place",
        }
    }

    pub fn of_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.code() == code)
    }
}

/// What asked for a torrent placed from another's files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrossSeedOrigin {
    Operator,
    /// An RSS feed, by its rule that matches items to torrents held here.
    Feed,
    /// An indexer searched for torrents held here.
    Indexer,
    /// A program that announced a release over the API.
    Announce,
}

impl CrossSeedOrigin {
    pub const ALL: [Self; 4] = [Self::Operator, Self::Feed, Self::Indexer, Self::Announce];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Feed => "feed",
            Self::Indexer => "indexer",
            Self::Announce => "announce",
        }
    }

    pub fn of_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|origin| origin.code() == code)
    }
}

/// Which files of a torrent are another torrent's too, by their index: one
/// bit each.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct LinkedFiles {
    count: u32,
    bits: Arc<[u8]>,
}

impl std::fmt::Debug for LinkedFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let linked: u32 = self.bits.iter().map(|byte| byte.count_ones()).sum();
        write!(f, "LinkedFiles({linked} of {})", self.count)
    }
}

impl LinkedFiles {
    // The format of `encode`: this byte, the number of files as four bytes,
    // the lowest first, then the bits, the lowest of each byte first.
    const FORMAT: u8 = 1;
    const HEAD: usize = 5;

    /// Those of `count` files that `linked` names.
    pub fn of(count: u32, linked: impl IntoIterator<Item = u32>) -> Self {
        let mut bits = vec![0u8; count.div_ceil(8) as usize];
        for file in linked.into_iter().filter(|file| *file < count) {
            bits[file as usize / 8] |= 1 << (file % 8);
        }
        Self {
            count,
            bits: bits.into(),
        }
    }

    /// Whether the file is another torrent's too. A file it does not know of
    /// may be.
    pub fn links(&self, file: usize) -> bool {
        file >= self.count as usize || self.bits[file / 8] & (1 << (file % 8)) != 0
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(Self::HEAD + self.bits.len());
        encoded.push(Self::FORMAT);
        encoded.extend_from_slice(&self.count.to_le_bytes());
        encoded.extend_from_slice(&self.bits);
        encoded
    }

    /// None for what `encode` never wrote.
    pub fn decode(encoded: &[u8]) -> Option<Self> {
        let (head, bits) = encoded.split_at_checked(Self::HEAD)?;
        let [Self::FORMAT, count @ ..] = head else {
            return None;
        };
        let count = u32::from_le_bytes(count.try_into().ok()?);
        let spare = match count % 8 {
            0 => 0,
            used => bits.last()? >> used,
        };
        (bits.len() == count.div_ceil(8) as usize && spare == 0).then(|| Self {
            count,
            bits: bits.into(),
        })
    }
}

/// A torrent whose files are links to another's. A code this build does not
/// know reads as None.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CrossSeed {
    /// The torrent its files were linked from, as of when this was read;
    /// None once that one is removed.
    pub source: Option<JobId>,
    pub link: Option<LinkKind>,
    pub origin: Option<CrossSeedOrigin>,
    /// The feed that asked for it, while that one is here.
    pub origin_id: Option<u32>,
    /// Which of its files are the source's, for one hard-linked that lacked
    /// some; None when every file is.
    pub linked_files: Option<LinkedFiles>,
}

/// What a category's name is followed by for a torrent Weaver made in it on
/// its own from another's files.
pub const SET_APART_SUFFIX: &str = ".cross-seed";

/// The category such a torrent is said to be in when it is in none.
pub const SET_APART_CATEGORY: &str = "cross-seed";

impl CrossSeed {
    /// One that is shown apart, whatever it was made from.
    pub const SET_APART: Self = Self {
        source: None,
        link: None,
        origin: Some(CrossSeedOrigin::Feed),
        origin_id: None,
        linked_files: None,
    };

    /// Whether it is shown apart from its category: every one the operator
    /// did not ask for, so an app that watches the category does not take
    /// its files for a download of its own.
    pub fn set_apart(&self) -> bool {
        self.origin != Some(CrossSeedOrigin::Operator)
    }
}

/// The category a torrent is said to be in to a client that lists it, for
/// one stored in `category` and placed as `cross_seed` says. One stored in a
/// category that is apart by its own name, as other tools make them, is in
/// that.
pub fn reported_category<'a>(
    category: Option<Cow<'a, str>>,
    cross_seed: Option<&CrossSeed>,
) -> Option<Cow<'a, str>> {
    if !cross_seed.is_some_and(CrossSeed::set_apart) {
        return category;
    }
    let apart = |category: &str| {
        let suffix = category.len().checked_sub(SET_APART_SUFFIX.len());
        category.eq_ignore_ascii_case(SET_APART_CATEGORY)
            || suffix
                .and_then(|at| category.get(at..))
                .is_some_and(|end| end.eq_ignore_ascii_case(SET_APART_SUFFIX))
    };
    Some(match category.filter(|category| !category.is_empty()) {
        Some(category) if apart(&category) => category,
        Some(category) => Cow::Owned(format!("{category}{SET_APART_SUFFIX}")),
        None => Cow::Borrowed(SET_APART_CATEGORY),
    })
}

/// Which of its files a torrent may write to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WritePolicy {
    #[default]
    Writable,
    /// Its files are another torrent's too: nothing is written to them.
    Linked,
    /// Those of its files are, and are never written. The others are its
    /// own.
    PartlyLinked(LinkedFiles),
}

impl WritePolicy {
    /// The policy of a torrent placed as `cross_seed` says. One whose link
    /// this build does not know may share its files, so it writes nothing.
    pub fn of(cross_seed: Option<&CrossSeed>) -> Self {
        let Some(placed) = cross_seed else {
            return Self::Writable;
        };
        match (placed.link, &placed.linked_files) {
            (Some(LinkKind::Cloned | LinkKind::Copied), _) => Self::Writable,
            // Files in place are the source's whole, whatever is kept.
            (Some(LinkKind::InPlace), _) => Self::Linked,
            (Some(LinkKind::HardLinked) | None, None) => Self::Linked,
            (Some(LinkKind::HardLinked) | None, Some(files)) => Self::PartlyLinked(files.clone()),
        }
    }

    /// Whether any file is another torrent's too.
    pub fn links_any(&self) -> bool {
        match self {
            Self::Writable => false,
            Self::Linked | Self::PartlyLinked(_) => true,
        }
    }

    /// Whether the file is.
    pub fn links(&self, file: usize) -> bool {
        match self {
            Self::Writable => false,
            Self::Linked => true,
            Self::PartlyLinked(files) => files.links(file),
        }
    }
}

/// Why a torrent whose files are another torrent's too stops: they are never
/// written, so nothing the files lack can be fetched into them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkedFault {
    #[error("the files are linked from another torrent, and nothing is written to them")]
    Write,
    #[error("a linked file no longer matches the torrent: piece {piece} failed its check")]
    Changed { piece: u32 },
}

impl LinkedFault {
    /// The fault `error` carries, itself or as what an i/o error was made
    /// from.
    pub fn of(error: &anyhow::Error) -> Option<Self> {
        error.chain().find_map(|cause| {
            let made_from = cause
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref);
            cause
                .downcast_ref::<Self>()
                .or_else(|| made_from?.downcast_ref())
                .copied()
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TorrentRecord {
    pub job_id: JobId,
    pub infohash_v1: Option<[u8; 20]>,
    pub infohash_v2: Option<[u8; 32]>,
    // Its metainfo's name, or the name a magnet gave until its metadata
    // came: what a magnet link to it carries.
    pub name: String,
    // The name the operator gave it, shown in place of `name` wherever a
    // person reads one; None while it goes by `name`.
    pub custom_name: Option<String>,
    pub source: TorrentSource,
    /// The one copy of the metainfo: the job's tree and the session's
    /// torrent are made from views of it.
    pub metainfo: Option<bytes::Bytes>,
    pub category_id: Option<u32>,
    pub added_at_ms: i64,
    // What the operator asked of it, or that a wind-down to the downloads
    // alone stopped it: then it resumes by itself when torrents are turned
    // on again. Writing any intent ends a wind-down's stop.
    pub kept: KeptIntent,
    pub forced: bool,
    pub completed_at_ms: Option<i64>,
    pub storage_dir: Option<String>,
    // Its own seeding policy; `None` inherits every leaf.
    pub policy_override: Option<SeedingPolicy>,
    // Whether its archives are extracted, as asked for it; `None` inherits.
    pub unpack: Option<bool>,
    // Whether its archives are extracted, as fixed when its job was built
    // from the override chain then, so a restart builds the same tree;
    // `None` until then.
    pub unpack_in_force: Option<bool>,
    // Whether its unpacking is over, whole or short: kept so a torrent
    // reopened after it, in this run or after a restart, does not unpack
    // again.
    pub unpack_over: bool,
    // How its unpacking came out, once over: kept so its unpack line
    // reads the same after a restart, which has no tee to ask again.
    pub unpack_end: Option<UnpackEnd>,
    // How many times its download has ended: the occurrence of its next
    // end, kept so a restart numbers that end on and its script runs once
    // for it.
    pub download_ends: u64,
    // The attributes its job was added with, set once at load and shared
    // with every view and queue item read from it.
    pub metadata: std::sync::Arc<[(String, String)]>,
    // Its own upload and download limits in bytes per second: None is
    // unlimited and zero holds that direction closed.
    pub upload_limit: Option<u64>,
    pub download_limit: Option<u64>,
    // Whether its pieces are fetched in order.
    pub sequential: bool,
    // Whether each file's first and last pieces are fetched first.
    pub first_last_piece_first: bool,
    // Whether the operator set it to super-seed; a check that ended short
    // of a seed turned it off.
    pub super_seeding: bool,
    // Whether it is on I2P: a tracker on I2P put it there, and it stays
    // there after that tracker is gone. Written true, never back.
    pub i2p: bool,
    // The directory it was asked to put its files under, None for its
    // category's, and how they are laid out there, None for a folder of
    // its own.
    pub save_path: Option<String>,
    pub content_layout: Option<ContentLayout>,
    // The directory its files sit in when they were placed outside a folder
    // of its own; None when they sit in its storage directory.
    pub files_dir: Option<String>,
    // Added in seed mode and not out of it yet: its session takes every
    // piece as had and checks each as a peer first asks for it.
    pub seed_mode: bool,
    // The directory it moves under once complete; None when it stays.
    pub move_to: Option<String>,
    // Where it stands in the download queue, the lowest first (libtorrent
    // `torrent::queue_position`). A seed keeps the place it had.
    pub queue_position: i64,
    // The pool member its route's session runs it on, by proxy id, while
    // its route has a pool: it stays there until that member fails.
    pub pool_member: Option<u32>,
    // Whether its metainfo marks it private, as a read of that metainfo
    // says; false while a magnet has none. Written with the metainfo, never
    // apart from it, so a list keeps a privacy in the table.
    pub private: bool,
    // How its files were placed when they are links to another torrent's;
    // None for one that has files of its own.
    pub cross_seed: Option<CrossSeed>,
}

impl TorrentRecord {
    /// The name a person reads: the operator's, else its own.
    pub fn shown_name(&self) -> &str {
        self.custom_name.as_deref().unwrap_or(&self.name)
    }

    /// What the operator asked of it: stopped, for one a wind-down stopped.
    pub const fn intent(&self) -> TorrentIntent {
        self.kept.intent()
    }

    /// Stopped by a wind-down to the downloads alone, not by the operator.
    pub fn wound_down(&self) -> bool {
        self.kept == KeptIntent::WoundDown
    }

    // The hashes it goes by: a torrent sharing either is a duplicate of it.
    pub fn infohashes(&self) -> Vec<Infohash> {
        self.infohash_v1
            .map(Infohash::V1)
            .into_iter()
            .chain(self.infohash_v2.map(Infohash::V2))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TorrentFile {
    pub index: u32,
    // Its path under the torrent's folder now: the name the operator gave
    // it, else its metainfo's.
    pub path: String,
    // Its metainfo's path, while the operator gave it another.
    pub original: Option<String>,
    pub length: u64,
    // The operator's level for the file; padding is always Ignored.
    pub priority: FilePriority,
}

/// The files of a torrent the operator renamed, by index: each one's path
/// under the torrent's folder now, components joined by `/`. A file named
/// as its metainfo names it is not here.
pub type Renamed = std::collections::BTreeMap<u32, String>;

/// A file's path under the torrent's folder now: its entry in `renamed`,
/// else `metainfo`, its metainfo's.
pub fn current_name<'a>(renamed: &'a Renamed, file: usize, metainfo: &'a str) -> &'a str {
    u32::try_from(file)
        .ok()
        .and_then(|file| renamed.get(&file))
        .map_or(metainfo, String::as_str)
}

impl TorrentFile {
    /// Whether the file is fetched at all: above Ignored.
    pub fn selected(&self) -> bool {
        self.priority.wanted()
    }
}

/// A file level as qBittorrent numbers it, in its API and in the resume
/// data it hands libtorrent (qBittorrent `BitTorrent::DownloadPriority`).
pub const fn file_priority_number(priority: FilePriority) -> u8 {
    match priority {
        FilePriority::Ignored => 0,
        FilePriority::Normal => 1,
        FilePriority::High => 6,
        FilePriority::Maximum => 7,
    }
}

/// The level a number names: the four qBittorrent defines and nothing else
/// (qBittorrent `BitTorrent::isValidDownloadPriority`).
pub const fn file_priority_of(number: u8) -> Option<FilePriority> {
    Some(match number {
        0 => FilePriority::Ignored,
        1 => FilePriority::Normal,
        6 => FilePriority::High,
        7 => FilePriority::Maximum,
        _ => return None,
    })
}

/// A torrent's file levels as stored: one number per file in the
/// metainfo's order, the normal files at the end left off, and nothing when
/// every file is normal. A file past the list is normal, as one is past
/// libtorrent resume data's `file_priority`.
pub fn file_priorities_str(levels: &[FilePriority]) -> Option<String> {
    let last = levels
        .iter()
        .rposition(|level| *level != FilePriority::Normal)?;
    Some(
        levels[..=last]
            .iter()
            .map(|level| char::from(b'0' + file_priority_number(*level)))
            .collect(),
    )
}

pub fn parse_file_priorities(value: &str) -> Option<Vec<FilePriority>> {
    value
        .chars()
        .map(|digit| file_priority_of(u8::try_from(digit.to_digit(10)?).ok()?))
        .collect()
}

/// How announcing to a tracker last went (qBittorrent
/// `TrackerEndpointState`, from libtorrent's announce entry).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrackerStatus {
    NotContacted,
    Working,
    /// Not answering, or an answer that does not parse.
    NotWorking,
    /// The tracker gave a failure reason (libtorrent `errors::tracker_failure`).
    TrackerError,
    /// No address of the tracker can be reached over the session's
    /// families (libtorrent `errors::announce_skipped`), or the tracker is on
    /// I2P and the torrent's route has no I2P.
    Unreachable,
    Disabled,
    /// The session speaks no protocol for its URL, such as HTTPS to a
    /// tracker on I2P: listed, never announced to (libtorrent
    /// `errors::unsupported_url_protocol`). Or the route's I2P router does
    /// not do what the tracker needs, as UDP over an external router.
    Unsupported,
}

/// Why the last announce to a tracker on I2P failed, as the route's router
/// answered it: one cause per thing the operator does about it, so causes
/// that call for the same action share one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrackerI2pCause {
    /// The tracker's destination was not found, or did not answer: it is
    /// offline, or not yet published.
    TrackerUnreached,
    /// The tracker's lease set is of a type, or has keys, this router does
    /// not use, or failed verification.
    TrackerIncompatible,
    /// The route's session has no tunnels to look the tracker up through.
    NoTunnels,
    /// The router knows no destination by the tracker's name.
    NameUnknown,
    /// The tracker's host is not a name the router reads.
    NameInvalid,
    /// The route's session is still opening.
    SessionStarting,
    /// No session is up on the route: none was opened, or the router or
    /// the route ended it.
    NoSession,
    /// The router is not running, stopped, or is stopping.
    RouterStopped,
    /// The router failed to start, or to take new settings.
    RouterFailed,
    /// The router cannot start: it has no bootstrap sources.
    RouterNeedsSources,
    /// The router cannot start: its bootstrap sources are invalid.
    RouterInvalidSources,
    /// The router cannot start: bootstrapping failed.
    RouterBootstrapFailed,
    /// The router cannot start: its identity cannot be read.
    RouterUnreadableIdentity,
    /// The router cannot start: it has no transport to use.
    RouterNoTransport,
    /// The router cannot start: its storage is unavailable.
    RouterStorage,
    /// The router has no room for another stream, lookup, garlic session
    /// or peer record.
    RouterFull,
    /// The router's name table is full.
    NamesFull,
    /// The datagram port the tracker's requests use is bound already.
    PortInUse,
    /// The router does not take the session's settings.
    SessionSettings,
    /// The random source failed.
    RandomUnavailable,
    /// The route's router does not do UDP to a tracker on I2P.
    UdpUnsupported,
    /// HTTPS to a tracker on I2P is not supported.
    HttpsUnsupported,
    /// A request was past the largest datagram the session sends.
    DatagramTooLarge,
    /// The external router's SAM bridge could not be reached, or its
    /// connection failed.
    SamUnreachable,
    /// The external router's SAM bridge refused, or broke its protocol.
    SamError,
}

/// A tracker the torrent names, its place in the announce list, and who
/// named it.
#[derive(Clone, PartialEq, Eq)]
pub struct TrackerEntry {
    pub tier: u32,
    pub url: String,
    pub named_by: NamedBy,
}

/// The tiers a session announces to, each tracker with who named it.
pub fn tracker_tiers(trackers: &[TrackerEntry]) -> Vec<Vec<weaver_torrent::tracker::Tracker>> {
    use weaver_torrent::tracker::Tracker;

    let mut tiers: Vec<(u32, Vec<Tracker>)> = Vec::new();
    for entry in trackers {
        let Ok(tracker) = Tracker::parse(&entry.url, entry.named_by) else {
            continue;
        };
        match tiers.last_mut() {
            Some((tier, named)) if *tier == entry.tier => named.push(tracker),
            _ => tiers.push((entry.tier, vec![tracker])),
        }
    }
    tiers.into_iter().map(|(_, named)| named).collect()
}

/// Use the session's own classification when saving the sticky I2P mark.
pub fn on_i2p(trackers: &[TrackerEntry]) -> bool {
    weaver_torrent::AddTorrentOptions::on_i2p(&tracker_tiers(trackers))
}

/// One replacement list and the network it leaves the torrent on.
#[derive(Clone)]
pub struct TrackerEdit {
    pub job_id: JobId,
    pub trackers: Vec<TrackerEntry>,
    pub i2p: bool,
}

impl TrackerEdit {
    pub fn new(job_id: JobId, trackers: Vec<TrackerEntry>, was_i2p: bool) -> Self {
        Self {
            job_id,
            i2p: was_i2p || on_i2p(&trackers),
            trackers,
        }
    }
}

impl std::fmt::Debug for TrackerEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redacted_tracker_url(&self.url))
    }
}

/// A web seed a magnet holds before its metainfo is known, and who named
/// it: its link (`NamedBy::Torrent`) or the operator. A magnet's list is in
/// the order they were named; it goes into the metainfo's `url-list` when
/// the metainfo comes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingWebSeed {
    pub url: String,
    pub named_by: NamedBy,
}

/// The longest web seed URL a torrent is given beside its file's own list,
/// in bytes: one its magnet link names, or one the operator adds, before
/// its metainfo and after it.
pub const MAX_ADDED_WEB_SEED_URL_BYTES: usize = 8_192;

/// The most web seeds a magnet holds before its metainfo: those its link
/// names and those the operator adds.
pub const MAX_ADDED_WEB_SEEDS: usize = 100;

/// How a tracker's naming is stored.
pub fn named_by_str(named_by: NamedBy) -> &'static str {
    match named_by {
        NamedBy::Torrent => "torrent",
        NamedBy::Operator => "operator",
    }
}

pub fn parse_named_by(value: &str) -> Option<NamedBy> {
    match value {
        "torrent" => Some(NamedBy::Torrent),
        "operator" => Some(NamedBy::Operator),
        _ => None,
    }
}

/// A tracker and how announcing to it is going.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TorrentTracker {
    pub tier: u32,
    pub url: String,
    pub named_by: NamedBy,
    pub status: TrackerStatus,
    /// An announce to it waits for its answer.
    pub updating: bool,
    pub last_announce_ms: Option<i64>,
    pub next_announce_ms: Option<i64>,
    /// The earliest the tracker takes the next announce: its last answer's
    /// floor (libtorrent `announce_endpoint::min_announce`).
    pub min_announce_ms: Option<i64>,
    /// The tracker's warning, or why the last announce failed.
    pub message: Option<String>,
    /// The cause of the last announce's failure, when the route's I2P
    /// router answered it. Read off the run, never stored.
    pub i2p_cause: Option<TrackerI2pCause>,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    /// Downloads the tracker has seen finish.
    pub downloaded: Option<u32>,
    /// Peers its last answer named.
    pub peers: Option<u32>,
    /// Failures in a row since it last answered.
    pub fails: u32,
    /// Who resolves its host: none for an address, else the route's naming.
    pub resolved_by: Option<ResolvedBy>,
}

impl std::fmt::Debug for TorrentTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TorrentTracker")
            .field("url", &format_args!("{}", redacted_tracker_url(&self.url)))
            .field("i2p_cause", &self.i2p_cause)
            .finish_non_exhaustive()
    }
}

pub use weaver_server_settings::torrents::TorrentCounters;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentInsert {
    Inserted,
    // A torrent with the same infohash is already this job.
    Duplicate(JobId),
    // A file of it is one this job, going with its files, is about to
    // delete: nothing was written.
    FilesLeaving(JobId),
}
