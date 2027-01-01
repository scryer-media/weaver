// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What was fetched to make cross-seeds. An item's row is written before its
// .torrent is asked for, and is what keeps a tracker from being asked for it
// twice: across polls, across restarts, and after a crash in between, when
// whether the tracker answered is not known.

use std::collections::HashMap;
use std::sync::LazyLock;

use weaver_server_db::persistence::WriteLabel;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, StoreDatastore, max_rows_for_engine,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_jobs::jobs::stored_word::StoredWord;
use weaver_server_postproc::post_processing::facts::CrossSeedFault;
pub use weaver_torrent::core::hash_id::InfoHashes;

use super::model::{CrossSeedOrigin, CrossSeedSourceKind};
use super::persistence::stored;
use super::queries::{TorrentDatabase, corrupt, count, hash, opt_u64};
use super::sealed::{open_metainfo, seal_metainfo};
use super::search_sources::AskedSource;

/// The most of a .torrent that is fetched and kept.
pub use weaver_torrent::core::torrent_metainfo::MAX_TORRENT_FILE_BYTES;

/// The rows one prune transaction removes.
pub const PRUNE_BATCH: i64 = 500;

/// How long after a fetch that failed the next may be made, in seconds, but
/// for its [`Jitter`]. One more than there are waits is the most an item is
/// fetched.
pub const FETCH_WAITS_SECS: [i64; 2] = [3_600, 6 * 3_600];

/// What a wait has added to it, up to a tenth of its own length, so that
/// those begun together do not end together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Jitter(u32);

impl Jitter {
    pub const NONE: Self = Self(0);
    /// The most there is: no wait is longer than with this.
    pub const MOST: Self = Self(u32::MAX);

    /// The part of the tenth that `draw`, any number, stands for.
    pub const fn of(draw: u32) -> Self {
        Self(draw)
    }

    /// `wait`, in seconds, with its part added.
    pub fn on(self, wait: i64) -> i64 {
        let most = i128::from(wait.max(0) / 10);
        let part = most * i128::from(self.0) / i128::from(u32::MAX);
        wait.saturating_add(i64::try_from(part).unwrap_or(0))
    }
}

/// How far the fetch of an item's .torrent is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnatchState {
    /// Asked for, or about to be. Left by a crash, it may have been served.
    Fetching,
    /// It came: it is never asked for again.
    Fetched,
    /// It did not come: it may be asked for again, once its wait is over.
    Failed,
    /// It did not come however often it was asked for: it is not again.
    GaveUp,
    /// Never asked for, and why is its decision.
    Skipped,
    /// A code this build does not know.
    Unknown,
}

impl SnatchState {
    pub const ALL: [Self; 6] = [
        Self::Fetching,
        Self::Fetched,
        Self::Failed,
        Self::GaveUp,
        Self::Skipped,
        Self::Unknown,
    ];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Fetching => "fetching",
            Self::Fetched => "fetched",
            Self::Failed => "failed",
            Self::GaveUp => "gave_up",
            Self::Skipped => "skipped",
            Self::Unknown => "unknown",
        }
    }

    pub fn of_code(code: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|state| state.code() == code)
            .unwrap_or(Self::Unknown)
    }
}

/// What came of an item a cross-seed was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnatchDecision {
    /// It was added as a cross-seed.
    Added,
    /// It was added lacking a little, which it fetches once it is checked.
    AddedPartly,
    /// It was added lacking more than it fetches unasked: it waits to be
    /// started.
    AddedWaiting,
    /// A dry run: it would be added as a cross-seed.
    WouldAdd,
    /// A dry run: it would be added lacking a little.
    WouldAddPartly,
    /// A dry run: it would be added lacking more than it fetches unasked.
    WouldAddWaiting,
    /// The torrent is here already.
    AlreadyHeld,
    /// No complete torrent here is of about the size the item says.
    NoSizeAlike,
    /// No torrent here has a file like its largest.
    NothingAlike,
    /// No torrent here has all its files.
    NoMatch,
    /// One here has some of its files, and lacks too much of it.
    TooMuchMissing,
    /// Files were paired with its own, and not proven to be them.
    NotProven,
    /// Its files could not be linked.
    NotPlaced,
    /// Two of its files have one path on the disk it would go on.
    PathTaken,
    /// A file that would be linked shares a piece with one not here.
    SharedPiece,
    /// Refused as an ordinary add of it would be.
    NotAdmitted,
    /// Its .torrent could not be fetched.
    FetchFailed,
    /// What it links to is no .torrent.
    NotATorrent,
    /// Its .torrent is larger than one may be.
    TooLarge,
    /// The item says no size.
    NoSize,
    /// What it waited for never came while its .torrent was kept.
    Expired,
    /// Its .torrent is kept, and does not open with this instance's key.
    Unreadable,
    /// A code this build does not know.
    Unknown,
}

impl SnatchDecision {
    pub const ALL: [Self; 23] = [
        Self::Added,
        Self::AddedPartly,
        Self::AddedWaiting,
        Self::WouldAdd,
        Self::WouldAddPartly,
        Self::WouldAddWaiting,
        Self::AlreadyHeld,
        Self::NoSizeAlike,
        Self::NothingAlike,
        Self::NoMatch,
        Self::TooMuchMissing,
        Self::NotProven,
        Self::NotPlaced,
        Self::PathTaken,
        Self::SharedPiece,
        Self::NotAdmitted,
        Self::FetchFailed,
        Self::NotATorrent,
        Self::TooLarge,
        Self::NoSize,
        Self::Expired,
        Self::Unreadable,
        Self::Unknown,
    ];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::AddedPartly => "added_partly",
            Self::AddedWaiting => "added_waiting",
            Self::WouldAdd => "would_add",
            Self::WouldAddPartly => "would_add_partly",
            Self::WouldAddWaiting => "would_add_waiting",
            Self::AlreadyHeld => "already_held",
            Self::NoSizeAlike => "no_size_alike",
            Self::NothingAlike => "nothing_alike",
            Self::NoMatch => "no_match",
            Self::TooMuchMissing => "too_much_missing",
            Self::NotProven => "not_proven",
            Self::NotPlaced => "not_placed",
            Self::PathTaken => "path_taken",
            Self::SharedPiece => "shared_piece",
            Self::NotAdmitted => "not_admitted",
            Self::FetchFailed => "fetch_failed",
            Self::NotATorrent => "not_a_torrent",
            Self::TooLarge => "too_large",
            Self::NoSize => "no_size",
            Self::Expired => "expired",
            Self::Unreadable => "unreadable",
            Self::Unknown => "unknown",
        }
    }

    /// Why it was not made a cross-seed, when something stood in the way of
    /// one that may have been. What is no cross-seed of anything here, or is
    /// here already, is none, nor is one that waited too long.
    pub const fn fault(self) -> Option<CrossSeedFault> {
        match self {
            Self::NotProven => Some(CrossSeedFault::NotProven),
            Self::NotPlaced => Some(CrossSeedFault::NotPlaced),
            Self::PathTaken => Some(CrossSeedFault::PathTaken),
            Self::SharedPiece => Some(CrossSeedFault::SharedPiece),
            Self::NotAdmitted => Some(CrossSeedFault::NotAdmitted),
            Self::FetchFailed => Some(CrossSeedFault::FetchFailed),
            Self::NotATorrent => Some(CrossSeedFault::NotATorrent),
            Self::TooLarge => Some(CrossSeedFault::TooLarge),
            Self::Unreadable => Some(CrossSeedFault::Unreadable),
            Self::Added
            | Self::AddedPartly
            | Self::AddedWaiting
            | Self::WouldAdd
            | Self::WouldAddPartly
            | Self::WouldAddWaiting
            | Self::AlreadyHeld
            | Self::NoSizeAlike
            | Self::NothingAlike
            | Self::NoMatch
            | Self::TooMuchMissing
            | Self::NoSize
            | Self::Expired
            | Self::Unknown => None,
        }
    }

    pub fn of_code(code: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|decision| decision.code() == code)
            .unwrap_or(Self::Unknown)
    }
}

/// Which item of which source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SnatchKey {
    pub origin: CrossSeedOrigin,
    pub origin_id: u32,
    /// The BLAKE3 of the item's guid, which is never kept itself.
    pub guid_hash: [u8; 32],
}

impl SnatchKey {
    fn args(&self) -> [SqlArg; 3] {
        [
            SqlArg::Text(self.origin.code().to_owned()),
            SqlArg::I64(i64::from(self.origin_id)),
            SqlArg::Bytes(self.guid_hash.to_vec()),
        ]
    }

    fn after(&self, first: impl IntoIterator<Item = SqlArg>) -> Vec<SqlArg> {
        first.into_iter().chain(self.args()).collect()
    }
}

/// The item a torrent is added for, and what that decides of it: written
/// with the torrent's own rows, or not at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnatchMade {
    pub key: SnatchKey,
    pub decision: SnatchDecision,
}

/// An item's row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snatch {
    pub state: SnatchState,
    /// None until it is known.
    pub decision: Option<SnatchDecision>,
    pub info_hash_v1: Option<[u8; 20]>,
    pub info_hash_v2: Option<[u8; 32]>,
    pub at: i64,
    /// How often it was asked for.
    pub attempts: u32,
    /// When it may be asked for again, or looked at again when it was not
    /// asked for; None when it is not to be.
    pub next_attempt_at: Option<i64>,
}

impl Snatch {
    /// Whether it is to be gone on with at `now`.
    pub fn due(&self, now: i64) -> bool {
        match self.state {
            SnatchState::Failed | SnatchState::Skipped => {
                self.next_attempt_at.is_some_and(|due| due <= now)
            }
            SnatchState::Fetching
            | SnatchState::Fetched
            | SnatchState::GaveUp
            | SnatchState::Unknown => false,
        }
    }

    /// The same of a fetch begun that nobody makes any more: it is one that
    /// failed when it began.
    pub fn left_due(&self, now: i64) -> bool {
        self.state == SnatchState::Fetching
            && self
                .wait(Jitter::MOST)
                .is_none_or(|wait| self.at.saturating_add(wait) <= now)
    }

    // How long after the last fetch made the next is; None when that was the
    // last.
    fn wait(&self, jitter: Jitter) -> Option<i64> {
        (self.attempts as usize)
            .checked_sub(1)
            .and_then(|made| FETCH_WAITS_SECS.get(made))
            .map(|wait| jitter.on(*wait))
    }
}

fn snatch_from_row(row: &SqlRow) -> Result<Snatch, StateError> {
    Ok(Snatch {
        state: SnatchState::of_code(&row.text("state")?),
        decision: row
            .opt_text("decision")?
            .map(|code| SnatchDecision::of_code(&code)),
        info_hash_v1: hash(row, TorrentColumn::InfoHashV1)?,
        info_hash_v2: hash(row, TorrentColumn::InfoHashV2)?,
        at: row.i64("at")?,
        attempts: attempts(row)?,
        next_attempt_at: row.opt_i64("next_attempt_at")?,
    })
}

fn guid_of(row: &SqlRow) -> Result<[u8; 32], StateError> {
    let guid = row.bytes("guid_hash")?;
    <[u8; 32]>::try_from(guid.as_slice()).map_err(|_| corrupt(TorrentColumn::GuidHash, guid.len()))
}

fn attempts(row: &SqlRow) -> Result<u32, StateError> {
    let attempts = row.i64("attempts")?;
    u32::try_from(attempts).map_err(|_| corrupt(TorrentColumn::Attempts, attempts))
}

/// The rows past one, the newest first and those of one time by their key:
/// that row's time twice, its key, and the most to read. The torrent made is
/// that of one still here.
pub const SNATCH_LIST_SQL: &str = "SELECT kept.origin, kept.origin_id, kept.guid_hash, \
            kept.state, kept.decision, kept.info_hash_v1, kept.info_hash_v2, kept.at, \
            kept.attempts, kept.next_attempt_at, made.job_id AS made_job_id, \
            placed.source_kind, placed.source_job_id, placed.usenet_job_id \
      FROM cross_seed_snatches kept \
      LEFT JOIN torrents made \
        ON made.job_id = kept.made_job_id AND made.retiring IS NULL \
      LEFT JOIN torrent_cross_seeds placed ON placed.job_id = made.job_id \
     WHERE kept.at <= {} \
       AND (kept.at < {} OR (kept.origin, kept.origin_id, kept.guid_hash) > ({}, {}, {})) \
     ORDER BY kept.at DESC, kept.origin, kept.origin_id, kept.guid_hash LIMIT {}";

/// Which row of the list one is, by its columns as they are stored: one of
/// an origin this build does not know has its place too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnatchPlace {
    pub at: i64,
    pub origin: StoredWord<CrossSeedOrigin>,
    pub origin_id: i64,
    pub guid_hash: Vec<u8>,
}

impl SnatchPlace {
    fn of(row: &SqlRow) -> Result<Self, StateError> {
        Ok(Self {
            at: row.i64("at")?,
            origin: StoredWord::read(row.text("origin")?),
            origin_id: row.i64("origin_id")?,
            guid_hash: row.bytes("guid_hash")?,
        })
    }

    // The time, for the bound the index is read from; then the whole place.
    fn args(self) -> [SqlArg; 5] {
        [
            SqlArg::I64(self.at),
            SqlArg::I64(self.at),
            SqlArg::Text(self.origin.as_str().to_owned()),
            SqlArg::I64(self.origin_id),
            SqlArg::Bytes(self.guid_hash),
        ]
    }
}

// Which rows are fetched and not decided. Its text, not a bind, is what the
// index of them is found by.
static IS_UNDECIDED: LazyLock<String> = LazyLock::new(|| {
    let fetched = SnatchState::Fetched.code();
    format!("state = '{fetched}' AND decision IS NULL")
});

/// The rows fetched and not decided, the oldest first: the time to begin at,
/// the row to begin past, and the most to read.
pub static UNDECIDED_SNATCHES_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT at, origin, origin_id, guid_hash \
           FROM cross_seed_snatches \
          WHERE at >= {{}} AND (at, origin, origin_id, guid_hash) > ({{}}, {{}}, {{}}, {{}}) \
            AND {} \
          ORDER BY at, origin, origin_id, guid_hash LIMIT {{}}",
        *IS_UNDECIDED
    )
});

/// An item whose .torrent is kept and that nothing came of yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UndecidedSnatch {
    pub at: i64,
    pub key: SnatchKey,
}

/// A page of the undecided rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndecidedPage {
    /// Those of an origin this build knows.
    pub rows: Vec<UndecidedSnatch>,
    /// Where the next page begins; None when this is the last.
    pub next: Option<UndecidedFrom>,
}

/// Where a read of the undecided rows begins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UndecidedFrom {
    /// With the rows written at this time.
    At(i64),
    /// Past this row.
    Past(SnatchPlace),
}

impl UndecidedFrom {
    pub fn at(&self) -> i64 {
        match self {
            Self::At(at) | Self::Past(SnatchPlace { at, .. }) => *at,
        }
    }
}

/// A row as the list shows it: whose item it is, but not which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedSnatch {
    /// None for a code this build does not know.
    pub origin: Option<CrossSeedOrigin>,
    pub origin_id: u32,
    pub snatch: Snatch,
    /// The torrent added for it, while that one is here.
    pub made: Option<JobId>,
    /// What that torrent's files were linked from; None for a code this
    /// build does not know.
    pub source_kind: Option<CrossSeedSourceKind>,
    /// Which torrent or Usenet job that is, while it is here.
    pub source: Option<JobId>,
    /// Where the page that ends with it goes on.
    pub place: SnatchPlace,
}

/// What there is of an item's .torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeptMetainfo {
    /// None is kept: it is pruned, or its row is gone.
    Gone,
    /// It is kept, and the instance key does not open it.
    Sealed,
    Open(Vec<u8>),
}

/// Whether the .torrent of a search's result is the caller's to fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BegunSnatch {
    Begun,
    /// Its row says it is not.
    Not,
    /// The search source was edited, or is gone.
    Changed,
}

const AT_KEY: &str = "origin = {} AND origin_id = {} AND guid_hash = {}";
const SNATCH_SQL: &str = "SELECT state, decision, info_hash_v1, info_hash_v2, at, \
            attempts, next_attempt_at \
      FROM cross_seed_snatches \
     WHERE origin = {} AND origin_id = {} AND guid_hash = {}";

async fn snatch_tx(tx: &mut SqlTx<'_>, key: &SnatchKey) -> Result<Option<Snatch>, StateError> {
    tx.fetch_optional(SNATCH_SQL, &key.args())
        .await?
        .as_ref()
        .map(snatch_from_row)
        .transpose()
}

/// Why an item is not fetched, and until when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Skip {
    pub decision: SnatchDecision,
    /// The time its row is given: that of the first look at it.
    pub at: i64,
    /// When it may be looked at again; None when it is not to be.
    pub next: Option<i64>,
}

// Begins the fetch of `key` at `now`, or skips it: where it has no row, or
// one that is due by then. Whether it did.
async fn put_tx(
    tx: &mut SqlTx<'_>,
    key: &SnatchKey,
    skip: Option<Skip>,
    now: i64,
) -> Result<bool, StateError> {
    let state = match skip {
        Some(_) => SnatchState::Skipped,
        None => SnatchState::Fetching,
    };
    let mut args = key.args().to_vec();
    args.extend([
        SqlArg::Text(state.code().to_owned()),
        SqlArg::OptText(skip.map(|skip| skip.decision.code().to_owned())),
        SqlArg::I64(skip.map_or(now, |skip| skip.at)),
        SqlArg::I64(i64::from(skip.is_none())),
        SqlArg::OptI64(skip.and_then(|skip| skip.next)),
        SqlArg::Text(SnatchState::Failed.code().to_owned()),
        SqlArg::Text(SnatchState::Skipped.code().to_owned()),
        SqlArg::I64(now),
    ]);
    let written = tx
        .execute(
            "INSERT INTO cross_seed_snatches \
                    (origin, origin_id, guid_hash, state, decision, at, attempts, \
                     next_attempt_at) \
             VALUES ({}, {}, {}, {}, {}, {}, {}, {}) \
             ON CONFLICT (origin, origin_id, guid_hash) DO UPDATE \
                SET state = excluded.state, decision = excluded.decision, at = excluded.at, \
                    attempts = cross_seed_snatches.attempts + excluded.attempts, \
                    next_attempt_at = excluded.next_attempt_at \
              WHERE cross_seed_snatches.state IN ({}, {}) \
                AND cross_seed_snatches.next_attempt_at <= {}",
            &args,
        )
        .await?;
    Ok(written > 0)
}

// Writes what came of an item, with the job added for it, and takes its
// .torrent away.
pub(super) async fn decide_tx(
    tx: &mut SqlTx<'_>,
    key: &SnatchKey,
    decision: SnatchDecision,
    hashes: Option<InfoHashes>,
    made: Option<JobId>,
) -> Result<(), StateError> {
    let (v1, v2) = hashes.map_or((None, None), |hashes| (hashes.v1, hashes.v2));
    tx.execute(
        &format!(
            "UPDATE cross_seed_snatches \
                SET state = {{}}, decision = {{}}, \
                    info_hash_v1 = {{}}, info_hash_v2 = {{}}, made_job_id = {{}} WHERE {AT_KEY}"
        ),
        &key.after([
            SqlArg::Text(SnatchState::Fetched.code().to_owned()),
            SqlArg::Text(decision.code().to_owned()),
            SqlArg::OptBytes(v1.map(|hash| hash.0.to_vec())),
            SqlArg::OptBytes(v2.map(|hash| hash.0.to_vec())),
            SqlArg::OptI64(made.map(|job_id| stored(job_id.0)).transpose()?),
        ]),
    )
    .await?;
    tx.execute(
        &format!("DELETE FROM cross_seed_snatch_metainfo WHERE {AT_KEY}"),
        &key.args(),
    )
    .await
    .map(drop)
}

// What of a source's a removal takes, at most as many rows as the third bind
// says: its snatches go, each with its .torrent, and the torrents it asked
// for forget it.
const FORGET_BATCHES: [&str; 2] = [
    "DELETE FROM cross_seed_snatches WHERE (origin, origin_id, guid_hash) IN \
            (SELECT origin, origin_id, guid_hash FROM cross_seed_snatches \
              WHERE origin = {} AND origin_id = {} LIMIT {})",
    "UPDATE torrent_cross_seeds SET origin_id = NULL WHERE job_id IN \
            (SELECT job_id FROM torrent_cross_seeds \
              WHERE origin = {} AND origin_id = {} LIMIT {})",
];

/// Takes away the rows of a source about to be removed, in transactions of
/// [`PRUNE_BATCH`] rows: the removal's own then finds next to none.
pub async fn forget_origin(
    datastore: &StoreDatastore,
    origin: CrossSeedOrigin,
    origin_id: u32,
) -> Result<(), StateError> {
    let args = [
        SqlArg::Text(origin.code().to_owned()),
        SqlArg::I64(i64::from(origin_id)),
        SqlArg::I64(PRUNE_BATCH),
    ];
    for sql in FORGET_BATCHES {
        while SqlRuntime::execute(datastore.write_exec(), sql, &args).await? >= PRUNE_BATCH as u64 {
        }
    }
    Ok(())
}

/// The rows of a source that is removed go with it, and the torrents it
/// asked for forget which one it was: those [`forget_origin`] left.
pub async fn forget_origin_tx(
    tx: &mut SqlTx<'_>,
    origin: CrossSeedOrigin,
    origin_id: u32,
) -> Result<(), StateError> {
    let args = [
        SqlArg::Text(origin.code().to_owned()),
        SqlArg::I64(i64::from(origin_id)),
    ];
    tx.execute(
        "DELETE FROM cross_seed_snatches WHERE origin = {} AND origin_id = {}",
        &args,
    )
    .await?;
    tx.execute(
        "UPDATE torrent_cross_seeds SET origin_id = NULL WHERE origin = {} AND origin_id = {}",
        &args,
    )
    .await?;
    Ok(())
}

pub trait CrossSeedSnatches {
    /// Marks the .torrent of `key` as being fetched, before it is asked for.
    /// None when it is the caller's to fetch; else the row that says it is
    /// not.
    fn begin_snatch(&self, key: SnatchKey, at: i64) -> Result<Option<Snatch>, StateError>;
    /// The same for a result of a search source, while it is still asked where it
    /// gave it.
    fn begin_search_snatch(
        &self,
        source: AskedSource,
        guid_hash: [u8; 32],
        at: i64,
    ) -> Result<BegunSnatch, StateError>;
    /// Records an item that is not fetched at `now`, and why.
    fn skip_snatch(&self, key: SnatchKey, skip: Skip, now: i64) -> Result<(), StateError>;
    /// The fetch begun failed, at `at`. When the next may be made; None when
    /// it was the last.
    fn fail_snatch(
        &self,
        key: SnatchKey,
        at: i64,
        jitter: Jitter,
    ) -> Result<Option<i64>, StateError>;
    /// The fetch begun never left, at `at`: it counts as none, and may be
    /// made again at once.
    fn unsent_snatch(&self, key: SnatchKey, at: i64) -> Result<(), StateError>;
    /// Takes up a fetch begun that nobody makes any more, as one more
    /// request for it: whether it did. One asked for as often as it may be
    /// is given up instead.
    fn retake_snatch(&self, key: SnatchKey, at: i64) -> Result<bool, StateError>;
    /// The fetch begun was answered, with a .torrent.
    fn keep_snatch(&self, key: SnatchKey, metainfo: &[u8], at: i64) -> Result<(), StateError>;
    /// What came of an item fetched: its .torrent is kept no longer.
    fn decide_snatch(
        &self,
        key: SnatchKey,
        decision: SnatchDecision,
        hashes: Option<InfoHashes>,
    ) -> Result<(), StateError>;
    fn snatch(&self, key: SnatchKey) -> Result<Option<Snatch>, StateError>;
    /// The torrent added for `key`, and how it was; None when none was.
    fn snatch_made(&self, key: SnatchKey) -> Result<Option<(JobId, SnatchDecision)>, StateError>;
    /// At most `limit` rows past `after`, the newest first.
    fn list_snatches(
        &self,
        after: Option<SnatchPlace>,
        limit: usize,
    ) -> Result<Vec<ListedSnatch>, StateError>;
    /// The rows there are of `guids` from one source, by guid: one read per
    /// bind-sized chunk.
    fn snatches_of(
        &self,
        origin: CrossSeedOrigin,
        origin_id: u32,
        guids: &[[u8; 32]],
    ) -> Result<HashMap<[u8; 32], Snatch>, StateError>;
    /// At most `limit` rows fetched and not decided, whatever asked for
    /// them, the oldest first.
    fn undecided_snatches(
        &self,
        from: UndecidedFrom,
        limit: usize,
    ) -> Result<UndecidedPage, StateError>;
    /// The .torrent kept for `key`.
    fn snatch_metainfo(&self, key: SnatchKey) -> Result<KeptMetainfo, StateError>;
    /// Ends the items not decided since `metainfo_before`, and removes the
    /// .torrents kept before it and the rows written before `rows_before`;
    /// how many of each. Nothing is written when there is none.
    fn prune_snatches(&self, metainfo_before: i64, rows_before: i64) -> Result<u64, StateError>;
}

impl<T: TorrentDatabase> CrossSeedSnatches for T {
    fn begin_snatch(&self, key: SnatchKey, at: i64) -> Result<Option<Snatch>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::BeginCrossSeedSnatch, |tx| {
                Box::pin(async move {
                    if put_tx(tx, &key, None, at).await? {
                        return Ok(None);
                    }
                    snatch_tx(tx, &key).await
                })
            })
            .await
        })
    }

    fn begin_search_snatch(
        &self,
        source: AskedSource,
        guid_hash: [u8; 32],
        at: i64,
    ) -> Result<BegunSnatch, StateError> {
        let key = SnatchKey {
            origin: CrossSeedOrigin::Search,
            origin_id: source.id,
            guid_hash,
        };
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::BeginSearchSnatch, |tx| {
                Box::pin(async move {
                    // Holds the source's row to the end of the transaction:
                    // no edit of it comes between.
                    let asked = tx
                        .execute(
                            "UPDATE cross_seed_search_sources SET generation = generation \
                              WHERE id = {} AND generation = {}",
                            &[
                                SqlArg::I64(i64::from(source.id)),
                                SqlArg::I64(source.generation),
                            ],
                        )
                        .await?;
                    if asked == 0 {
                        return Ok(BegunSnatch::Changed);
                    }
                    let begun = put_tx(tx, &key, None, at).await?;
                    Ok(if begun {
                        BegunSnatch::Begun
                    } else {
                        BegunSnatch::Not
                    })
                })
            })
            .await
        })
    }

    fn skip_snatch(&self, key: SnatchKey, skip: Skip, now: i64) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::SkipCrossSeedSnatch, |tx| {
                Box::pin(async move { put_tx(tx, &key, Some(skip), now).await.map(drop) })
            })
            .await
        })
    }

    fn fail_snatch(
        &self,
        key: SnatchKey,
        at: i64,
        jitter: Jitter,
    ) -> Result<Option<i64>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::FailCrossSeedSnatch, |tx| {
                Box::pin(async move {
                    // Its feed was removed while it was fetched.
                    let Some(was) = snatch_tx(tx, &key).await? else {
                        return Ok(None);
                    };
                    let next = was.wait(jitter).map(|wait| at.saturating_add(wait));
                    let state = match next {
                        Some(_) => SnatchState::Failed,
                        None => SnatchState::GaveUp,
                    };
                    tx.execute(
                        &format!(
                            "UPDATE cross_seed_snatches \
                                SET state = {{}}, decision = {{}}, next_attempt_at = {{}} \
                              WHERE {AT_KEY}"
                        ),
                        &key.after([
                            SqlArg::Text(state.code().to_owned()),
                            SqlArg::Text(SnatchDecision::FetchFailed.code().to_owned()),
                            SqlArg::OptI64(next),
                        ]),
                    )
                    .await?;
                    Ok(next)
                })
            })
            .await
        })
    }

    fn unsent_snatch(&self, key: SnatchKey, at: i64) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                &format!(
                    "UPDATE cross_seed_snatches \
                        SET state = {{}}, decision = {{}}, next_attempt_at = {{}}, \
                            attempts = attempts - 1 \
                      WHERE {AT_KEY} AND state = {{}} AND attempts > 0"
                ),
                &key.after([
                    SqlArg::Text(SnatchState::Failed.code().to_owned()),
                    SqlArg::Text(SnatchDecision::FetchFailed.code().to_owned()),
                    SqlArg::I64(at),
                ])
                .into_iter()
                .chain([SqlArg::Text(SnatchState::Fetching.code().to_owned())])
                .collect::<Vec<_>>(),
            )
            .await
            .map(drop)
        })
    }

    fn retake_snatch(&self, key: SnatchKey, at: i64) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::RetakeCrossSeedSnatch, |tx| {
                Box::pin(async move {
                    let was = snatch_tx(tx, &key).await?;
                    let Some(was) = was.filter(|was| was.state == SnatchState::Fetching) else {
                        return Ok(false);
                    };
                    let again = was.attempts as usize <= FETCH_WAITS_SECS.len();
                    let (state, decision) = if again {
                        (SnatchState::Fetching, None)
                    } else {
                        (SnatchState::GaveUp, Some(SnatchDecision::FetchFailed))
                    };
                    tx.execute(
                        &format!(
                            "UPDATE cross_seed_snatches \
                                SET state = {{}}, decision = {{}}, at = {{}}, \
                                    attempts = attempts + {{}} \
                              WHERE {AT_KEY}"
                        ),
                        &key.after([
                            SqlArg::Text(state.code().to_owned()),
                            SqlArg::OptText(decision.map(|decision| decision.code().to_owned())),
                            SqlArg::I64(at),
                            SqlArg::I64(i64::from(again)),
                        ]),
                    )
                    .await?;
                    Ok(again)
                })
            })
            .await
        })
    }

    fn keep_snatch(&self, key: SnatchKey, metainfo: &[u8], at: i64) -> Result<(), StateError> {
        if metainfo.len() > MAX_TORRENT_FILE_BYTES {
            return Err(super::row_fault::TorrentRowFault::MetainfoTooLarge.into());
        }
        let sealed = seal_metainfo(self.borrow().encryption_key(), metainfo)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::KeepCrossSeedSnatch, |tx| {
                let sealed = sealed.clone();
                Box::pin(async move {
                    let kept = tx
                        .execute(
                            &format!("UPDATE cross_seed_snatches SET state = {{}} WHERE {AT_KEY}"),
                            &key.after([SqlArg::Text(SnatchState::Fetched.code().to_owned())]),
                        )
                        .await?;
                    // Its feed was removed while it was fetched.
                    if kept == 0 {
                        return Ok(());
                    }
                    let mut args = key.args().to_vec();
                    args.extend([SqlArg::Bytes(sealed), SqlArg::I64(at)]);
                    tx.execute(
                        "INSERT INTO cross_seed_snatch_metainfo \
                                (origin, origin_id, guid_hash, metainfo, at) \
                         VALUES ({}, {}, {}, {}, {}) \
                         ON CONFLICT (origin, origin_id, guid_hash) DO UPDATE \
                            SET metainfo = excluded.metainfo, at = excluded.at",
                        &args,
                    )
                    .await
                    .map(drop)
                })
            })
            .await
        })
    }

    fn decide_snatch(
        &self,
        key: SnatchKey,
        decision: SnatchDecision,
        hashes: Option<InfoHashes>,
    ) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DecideCrossSeedSnatch, |tx| {
                Box::pin(async move { decide_tx(tx, &key, decision, hashes, None).await })
            })
            .await
        })
    }

    fn snatch_made(&self, key: SnatchKey) -> Result<Option<(JobId, SnatchDecision)>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let made = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!(
                    "SELECT made_job_id, decision FROM cross_seed_snatches \
                      WHERE {AT_KEY} AND made_job_id IS NOT NULL AND decision IS NOT NULL"
                ),
                &key.args(),
            )
            .await?;
            made.map(|row| {
                Ok((
                    JobId(count(&row, TorrentColumn::MadeJobId)?),
                    SnatchDecision::of_code(&row.text("decision")?),
                ))
            })
            .transpose()
        })
    }

    fn snatch(&self, key: SnatchKey) -> Result<Option<Snatch>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), SNATCH_SQL, &key.args())
                .await?
                .as_ref()
                .map(snatch_from_row)
                .transpose()
        })
    }

    fn list_snatches(
        &self,
        after: Option<SnatchPlace>,
        limit: usize,
    ) -> Result<Vec<ListedSnatch>, StateError> {
        // Every row is past one of a time that never comes.
        let after = after.unwrap_or(SnatchPlace {
            at: i64::MAX,
            origin: StoredWord::default(),
            origin_id: 0,
            guid_hash: Vec::new(),
        });
        let mut args = after.args().to_vec();
        args.push(SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), SNATCH_LIST_SQL, &args)
                .await?
                .iter()
                .map(|row| {
                    let origin_id = row.i64("origin_id")?;
                    Ok(ListedSnatch {
                        origin: CrossSeedOrigin::of_code(&row.text("origin")?),
                        origin_id: u32::try_from(origin_id)
                            .map_err(|_| corrupt(TorrentColumn::OriginId, origin_id))?,
                        snatch: snatch_from_row(row)?,
                        made: row
                            .opt_i64("made_job_id")?
                            .map(|_| count(row, TorrentColumn::MadeJobId))
                            .transpose()?
                            .map(JobId),
                        source_kind: row
                            .opt_text("source_kind")?
                            .and_then(|code| CrossSeedSourceKind::of_code(&code)),
                        source: match opt_u64(row, TorrentColumn::SourceJobId)? {
                            None => opt_u64(row, TorrentColumn::UsenetJobId)?,
                            torrent => torrent,
                        }
                        .map(JobId),
                        place: SnatchPlace::of(row)?,
                    })
                })
                .collect()
        })
    }

    fn snatches_of(
        &self,
        origin: CrossSeedOrigin,
        origin_id: u32,
        guids: &[[u8; 32]],
    ) -> Result<HashMap<[u8; 32], Snatch>, StateError> {
        let mut found = HashMap::with_capacity(guids.len());
        if guids.is_empty() {
            return Ok(found);
        }
        let guids = guids.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            // Two binds name the source.
            let chunk = max_rows_for_engine(datastore.engine(), 1).saturating_sub(2);
            for guids in guids.chunks(chunk) {
                let mut args = vec![
                    SqlArg::Text(origin.code().to_owned()),
                    SqlArg::I64(i64::from(origin_id)),
                ];
                args.extend(guids.iter().map(|guid| SqlArg::Bytes(guid.to_vec())));
                let sql = format!(
                    "SELECT guid_hash, state, decision, info_hash_v1, info_hash_v2, at, \
                            attempts, next_attempt_at \
                       FROM cross_seed_snatches \
                      WHERE origin = {{}} AND origin_id = {{}} AND guid_hash IN ({})",
                    vec!["{}"; guids.len()].join(", ")
                );
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    found.insert(guid_of(&row)?, snatch_from_row(&row)?);
                }
            }
            Ok(found)
        })
    }

    fn undecided_snatches(
        &self,
        from: UndecidedFrom,
        limit: usize,
    ) -> Result<UndecidedPage, StateError> {
        // No row is before one with no origin, no id and an empty hash.
        let past = match from {
            UndecidedFrom::At(at) => SnatchPlace {
                at,
                origin: StoredWord::default(),
                origin_id: 0,
                guid_hash: Vec::new(),
            },
            UndecidedFrom::Past(place) => place,
        };
        let mut args = past.args().to_vec();
        args.push(SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let read = SqlRuntime::fetch_all(datastore.read_exec(), &UNDECIDED_SNATCHES_SQL, &args)
                .await?;
            let next = match read.last() {
                Some(last) if read.len() == limit => {
                    Some(UndecidedFrom::Past(SnatchPlace::of(last)?))
                }
                _ => None,
            };
            let mut rows = Vec::with_capacity(read.len());
            for row in &read {
                let Some(origin) = CrossSeedOrigin::of_code(&row.text("origin")?) else {
                    continue;
                };
                let origin_id = row.i64("origin_id")?;
                rows.push(UndecidedSnatch {
                    at: row.i64("at")?,
                    key: SnatchKey {
                        origin,
                        origin_id: u32::try_from(origin_id)
                            .map_err(|_| corrupt(TorrentColumn::OriginId, origin_id))?,
                        guid_hash: guid_of(row)?,
                    },
                });
            }
            Ok(UndecidedPage { rows, next })
        })
    }

    fn snatch_metainfo(&self, key: SnatchKey) -> Result<KeptMetainfo, StateError> {
        let datastore = self.borrow().datastore();
        let sealed = self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("SELECT metainfo FROM cross_seed_snatch_metainfo WHERE {AT_KEY}"),
                &key.args(),
            )
            .await?
            .map(|row| row.bytes("metainfo"))
            .transpose()
        })?;
        let Some(sealed) = sealed else {
            return Ok(KeptMetainfo::Gone);
        };
        Ok(
            match open_metainfo(self.borrow().encryption_key(), sealed) {
                Ok(metainfo) => KeptMetainfo::Open(metainfo),
                Err(error) => {
                    tracing::warn!(%error, "a .torrent kept to make a cross-seed does not open");
                    KeptMetainfo::Sealed
                }
            },
        )
    }

    fn prune_snatches(&self, metainfo_before: i64, rows_before: i64) -> Result<u64, StateError> {
        let mut pruned = 0;
        let undecided = format!("{} AND ", *IS_UNDECIDED);
        let expire = "UPDATE cross_seed_snatches SET decision = {}";
        let expired = SqlArg::Text(SnatchDecision::Expired.code().to_owned());
        for (table, only, change, bound, before) in [
            (
                "cross_seed_snatches",
                undecided.as_str(),
                expire,
                Some(expired),
                metainfo_before,
            ),
            (
                "cross_seed_snatch_metainfo",
                "",
                "DELETE FROM cross_seed_snatch_metainfo",
                None,
                metainfo_before,
            ),
            (
                "cross_seed_snatches",
                "",
                "DELETE FROM cross_seed_snatches",
                None,
                rows_before,
            ),
        ] {
            let only = only.to_owned();
            let datastore = self.borrow().datastore();
            let look = format!("SELECT 1 AS due FROM {table} WHERE {only}at < {{}} LIMIT 1");
            let due = self.borrow().run_sql_blocking_read(async move {
                SqlRuntime::fetch_optional(datastore.read_exec(), &look, &[SqlArg::I64(before)])
                    .await
                    .map(|due| due.is_some())
            })?;
            if !due {
                continue;
            }
            let datastore = self.borrow().datastore();
            pruned += self.borrow().run_sql_blocking(async move {
                let mut pruned = 0;
                let args: Vec<_> = bound
                    .into_iter()
                    .chain([SqlArg::I64(before), SqlArg::I64(PRUNE_BATCH)])
                    .collect();
                loop {
                    let batch = SqlRuntime::execute(
                        datastore.write_exec(),
                        &format!(
                            "{change} WHERE (origin, origin_id, guid_hash) IN \
                                    (SELECT origin, origin_id, guid_hash FROM {table} \
                                      WHERE {only}at < {{}} ORDER BY at LIMIT {{}})"
                        ),
                        &args,
                    )
                    .await?;
                    pruned += batch;
                    if batch < PRUNE_BATCH as u64 {
                        return Ok(pruned);
                    }
                }
            })?;
        }
        Ok(pruned)
    }
}
