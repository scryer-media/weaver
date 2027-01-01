// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An upload job's row and the states it moves through.

use weaver_posting::{PostFailureReason, PostStage};
use weaver_server_db::persistence::encryption::SealFault;

use crate::code::UploadErrorCode;

// What an upload job uploads. The stored value is the code; it never
// changes once released.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UploadKind {
    // A post to usenet.
    Usenet,
    // A .torrent made from a file or folder, seeded when asked.
    Torrent,
}

// Where a Usenet job's archive password is given: in the NZB's head, or
// only to whoever reads the job. The stored value is the code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PasswordPlace {
    InNzb,
    Apart,
}

impl PasswordPlace {
    pub const ALL: [Self; 2] = [Self::InNzb, Self::Apart];

    pub const fn code(self) -> i64 {
        match self {
            Self::Apart => 0,
            Self::InNzb => 1,
        }
    }

    pub fn from_code(code: i64) -> Option<Self> {
        Self::ALL.into_iter().find(|place| place.code() == code)
    }

    pub const fn in_nzb(self) -> bool {
        match self {
            Self::InNzb => true,
            Self::Apart => false,
        }
    }
}

// The place as a job's row says it: one a later version wrote is not known
// here, and the row still reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoredPlace {
    Known(PasswordPlace),
    Unknown(i64),
}

impl StoredPlace {
    pub fn from_code(code: i64) -> Self {
        PasswordPlace::from_code(code).map_or(Self::Unknown(code), Self::Known)
    }
}

// A Usenet job's archive password as it is written. Its text is never
// printed in debug output.
#[derive(Clone, PartialEq, Eq)]
pub struct JobPassword {
    pub text: String,
    pub place: PasswordPlace,
}

impl std::fmt::Debug for JobPassword {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobPassword")
            .field("place", &self.place)
            .finish_non_exhaustive()
    }
}

// Why a stored archive password cannot be read, now or on a later try.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PasswordUnreadable {
    // The place it is given in is a code this version does not know; none
    // was stored when the code is not there.
    #[error("the place it is given in is not known: {}", .0.unwrap_or(-1))]
    Place(Option<i64>),
    #[error("there is no encryption key to open it with")]
    NoKey,
    #[error("it could not be opened: {0}")]
    Sealed(#[source] SealFault),
}

// A torrent job's stored lists of URLs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentList {
    Trackers,
    WebSeeds,
}

impl TorrentList {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Trackers => "trackers",
            Self::WebSeeds => "web seeds",
        }
    }
}

impl std::fmt::Display for TorrentList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

// Why a torrent job's stored texts cannot be read, now or on a later try.
// What it prints holds nothing of a URL, which carries a tracker's passkey.
#[derive(Debug, thiserror::Error)]
pub enum TextsUnreadable {
    #[error("stored posting {list} is not valid: {fault}")]
    Sealed {
        list: TorrentList,
        #[source]
        fault: SealFault,
    },
    // An opened list does not decode.
    #[error("stored posting {list} is not valid: {error}")]
    List {
        list: TorrentList,
        #[source]
        error: weaver_json::JsonError,
    },
}

impl UploadKind {
    pub const ALL: [Self; 2] = [Self::Usenet, Self::Torrent];

    pub const fn code(self) -> i64 {
        match self {
            Self::Usenet => 0,
            Self::Torrent => 1,
        }
    }

    pub fn from_code(code: i64) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.code() == code)
    }
}

// What came of asking one of many jobs to move to another status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusMove {
    Moved,
    // It is not of the kind asked for, or not in a status it moves from.
    Stands {
        kind: UploadKind,
        status: UploadStatus,
    },
    // There is no such job.
    Gone,
    // It stood where it moves from when it was read, and no longer did when
    // it was written.
    Passed,
}

// Where an upload job stands. The stored value is the code; it never
// changes once released. A torrent job uses Queued, Preparing (listing and
// hashing), Paused, Created, Failed and Cancelled; it is never held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UploadStatus {
    // Waiting its turn.
    Queued,
    // Its inputs checked and its recovery set made.
    Preparing,
    Posting,
    // Every article sent; the last checks are under way.
    Checking,
    // Paused by the operator.
    Paused,
    // Held because posting is off or no server may post.
    Held,
    Posted,
    Failed,
    Cancelled,
    // A torrent job's .torrent is made.
    Created,
}

impl UploadStatus {
    pub const ALL: [Self; 10] = [
        Self::Queued,
        Self::Preparing,
        Self::Posting,
        Self::Checking,
        Self::Paused,
        Self::Held,
        Self::Posted,
        Self::Failed,
        Self::Cancelled,
        Self::Created,
    ];

    pub const fn code(self) -> i64 {
        match self {
            Self::Queued => 0,
            Self::Preparing => 1,
            Self::Posting => 2,
            Self::Checking => 3,
            Self::Paused => 4,
            Self::Held => 5,
            Self::Posted => 6,
            Self::Failed => 7,
            Self::Cancelled => 8,
            Self::Created => 9,
        }
    }

    pub fn from_code(code: i64) -> Option<Self> {
        Self::ALL.into_iter().find(|status| status.code() == code)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Preparing => "preparing",
            Self::Posting => "posting",
            Self::Checking => "checking",
            Self::Paused => "paused",
            Self::Held => "held",
            Self::Posted => "posted",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Created => "created",
        }
    }

    // Done: nothing more happens to the job but its removal.
    pub const fn settled(self) -> bool {
        matches!(
            self,
            Self::Posted | Self::Failed | Self::Cancelled | Self::Created
        )
    }

    // A run of the job is under way.
    pub const fn running(self) -> bool {
        matches!(self, Self::Preparing | Self::Posting | Self::Checking)
    }

    // The operator may remove the job: settled, or not running.
    pub const fn removable(self) -> bool {
        self.settled() || matches!(self, Self::Queued | Self::Paused | Self::Held)
    }
}

// Every unsettled status has a code under this one, every settled status
// one at or above it: the statements that ask for unsettled jobs range on
// the `(status, id)` index with it.
pub(crate) const FIRST_SETTLED_CODE: i64 = 6;

// One upload job as listed: no resume state, no NZB.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadJobRow {
    pub id: u64,
    pub kind: UploadKind,
    pub name: String,
    pub status: UploadStatus,
    // Milliseconds since the Unix epoch.
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub settled_at: Option<i64>,
    pub profile_name: Option<String>,
    pub base_dir: String,
    pub total_bytes: u64,
    pub total_articles: u64,
    pub counters: UploadCounters,
    pub error_code: Option<UploadErrorCode>,
    pub error_text: Option<String>,
    // Why a failed run ended, beside its code, when it says.
    pub failure: Option<JobFailure>,
    pub nzb_path: Option<String>,
    pub nzb_len: Option<u64>,
    pub nzb_blake3: Option<[u8; 32]>,
    // The folder its staging is in, fixed when it first started; none for
    // a job that never started, which has no staging.
    pub staging_dir: Option<String>,
    // What its staging still needs, as the queue's pick reads it: what it
    // was made with, none once it started, then what was last measured.
    pub staging_bytes: u64,
    // The servers it chose to post to, in the order it takes them; empty
    // for every server that may post. Fixed when it was made.
    pub servers: Vec<u32>,
    // Where its archive's password is given; none when the archive has no
    // password. The password itself is read by id alone.
    pub password: Option<StoredPlace>,
}

impl UploadJobRow {
    // The job's NZB lists only the articles accepted before it failed: a
    // failed job keeps an NZB only of that kind.
    pub fn nzb_incomplete(&self) -> bool {
        self.status == UploadStatus::Failed && self.nzb_path.is_some()
    }
}

// What a rule reads of an upload job: its row without what only the job's
// own page shows, with what its torrent row adds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadOutline {
    pub id: u64,
    pub kind: UploadKind,
    pub name: String,
    pub status: UploadStatus,
    // Milliseconds since the Unix epoch.
    pub created_at: i64,
    pub settled_at: Option<i64>,
    pub profile_name: Option<String>,
    pub base_dir: String,
    pub total_bytes: u64,
    pub total_articles: u64,
    pub counters: UploadCounters,
    pub error_code: Option<UploadErrorCode>,
    pub has_password: bool,
    // The private option of the .torrent it makes; false for a post.
    pub private: bool,
    // How many pieces its .torrent has; none for a post.
    pub total_pieces: Option<u64>,
}

// What a job's runs have done, as last saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UploadCounters {
    pub posted_articles: u64,
    // Distinct articles a server accepted, earlier runs included: delivered,
    // or accepted and not since found missing. A part posted again counts
    // once.
    pub accepted_articles: u64,
    pub failed_tries: u64,
    pub reposts: u64,
    pub elapsed_ms: u64,
}

// A job to write: its row and its plan.
#[derive(Debug, Clone)]
pub struct NewUploadJob {
    pub kind: UploadKind,
    pub name: String,
    pub created_at: i64,
    pub profile_name: Option<String>,
    pub base_dir: String,
    pub total_bytes: u64,
    pub total_articles: u64,
    // What its staging needs on the intermediate disk.
    pub staging_bytes: u64,
    // The engine's encoded plan and its format version, written once.
    pub plan_format: u16,
    pub plan: Vec<u8>,
    pub tags: Vec<String>,
    // The servers it chose, in order; empty for every server that may post.
    pub servers: Vec<u32>,
    // Its archive's password, sealed as it is written.
    pub password: Option<JobPassword>,
}

// A job's saved state as the engine encoded it: the plan, and the last
// checkpoint once one is saved, each with its format version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedState {
    pub plan_format: i64,
    pub plan: Vec<u8>,
    pub checkpoint: Option<(i64, Vec<u8>)>,
}

// How a job ended.
#[derive(Debug, Clone)]
pub struct Settle {
    pub status: UploadStatus,
    pub settled_at: i64,
    pub counters: UploadCounters,
    // The job's files as the run posted them, once it knew every one's real
    // size; none leaves the row's figures as they are.
    pub totals: Option<RunTotals>,
    pub error: Option<(UploadErrorCode, String)>,
    // Why the run ended, beside the error's code, when it says.
    pub failure: Option<JobFailure>,
    // Path, length and BLAKE3 of the NZB written.
    pub nzb: Option<(String, u64, [u8; 32])>,
}

// The most characters a failure's reason, server host, Message-ID, stage or
// reply text keeps; a longer one is cut at write.
pub const MAX_FAILURE_FIELD_CHARS: usize = 255;

// Why a failed job's run ended. The stored value is the code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobFailureReason {
    Post(PostFailureReason),
    // The run's own task ended before it could say how the post went.
    Panicked,
}

impl JobFailureReason {
    const PANICKED: &'static str = "PANICKED";

    pub const fn code(self) -> &'static str {
        match self {
            Self::Post(reason) => reason.code(),
            Self::Panicked => Self::PANICKED,
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            Self::PANICKED => Some(Self::Panicked),
            code => PostFailureReason::from_code(code).map(Self::Post),
        }
    }
}

// Why a failed job's run ended, beside its error code: a stable reason, and
// the last try of the part that was not delivered when it had one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobFailure {
    pub reason: JobFailureReason,
    pub last_try: Option<LastTry>,
}

// A part's last try: the host of the server it went to (never its login),
// its Message-ID, the stage it stood at, the server's last reply, and its
// sends and Message-IDs. A try of no article (a login the server refused)
// has no Message-ID, sends or Message-IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastTry {
    pub server: Option<String>,
    pub message_id: Option<String>,
    pub stage: PostStage,
    pub reply_code: Option<u16>,
    pub reply_text: Option<String>,
    pub sends: Option<u32>,
    pub message_ids: Option<u32>,
}

// A job's files and articles as posted: its archive and recovery files at
// their real sizes, in place of the estimates it was made with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunTotals {
    pub bytes: u64,
    pub articles: u64,
}

// Unsettled jobs by status: how many in all, and how many are neither
// paused nor held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatusCounts {
    pub unsettled: usize,
    pub active: usize,
    // Of the active, those a run was under way for.
    pub interrupted: usize,
    pub held: usize,
}

// A torrent job's format: the stored code never changes once released.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TorrentJobFormat {
    V1,
    V2,
    Hybrid,
}

impl TorrentJobFormat {
    pub const ALL: [Self; 3] = [Self::V1, Self::V2, Self::Hybrid];

    pub const fn code(self) -> i64 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
            Self::Hybrid => 3,
        }
    }

    pub fn from_code(code: i64) -> Option<Self> {
        Self::ALL.into_iter().find(|format| format.code() == code)
    }
}

// The most trackers and web seeds a torrent job takes, the longest URL, and
// the longest comment or source text, in bytes. Checked at write.
pub const MAX_TORRENT_TRACKERS: usize = 256;
pub const MAX_TORRENT_WEB_SEEDS: usize = 64;
pub const MAX_TORRENT_URL_BYTES: usize = 4096;
pub const MAX_TORRENT_TEXT_BYTES: usize = 4096;

// What a torrent job was asked for: written with the job, read by a run
// and by the job's listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentOptions {
    pub source_path: String,
    pub format: TorrentJobFormat,
    // Chosen when the job was made: asked for, or the automatic size.
    pub piece_length: u32,
    // The piece size asked for: 0 when it was left to the payload's size.
    pub requested_piece_length: u32,
    pub total_pieces: u64,
    pub private: bool,
    pub ignore_dotfiles: bool,
    pub start_seeding: bool,
}

// The text a torrent job writes into its .torrent: kept apart from its
// options, read by a run and by a view that shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TorrentTexts {
    // Tiers of tracker URLs, in order.
    pub trackers: Vec<Vec<String>>,
    pub web_seeds: Vec<String>,
    pub comment: Option<String>,
    pub source: Option<String>,
}

// The .torrent a job made: its file, and its info hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MadeTorrent {
    pub path: String,
    // The .torrent's length. The file at `path` may be sealed and longer.
    pub len: u64,
    // The hash of the file at `path`, as kept.
    pub blake3: [u8; 32],
    pub info_hash_v1: Option<[u8; 20]>,
    pub info_hash_v2: Option<[u8; 32]>,
}

// A torrent job's row of `upload_torrents`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadTorrentRow {
    pub job_id: u64,
    pub options: TorrentOptions,
    pub made: Option<MadeTorrent>,
    pub seed_job_id: Option<u64>,
}

// One job removed or pruned: its id and the files it made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedFiles {
    pub id: u64,
    pub nzb_path: Option<String>,
    pub torrent_path: Option<String>,
}
