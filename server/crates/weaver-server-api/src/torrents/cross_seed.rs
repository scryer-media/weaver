// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds: torrents seeded from links to another torrent's files, or to
// those a finished Usenet job delivered. What
// was made from what, what was asked for, and the operator's own add.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use graphql_turbo::{
    Context, Enum, InputObject, Object, OneofObject, Result, SimpleObject, Upload,
};
use weaver_server_core::jobs::class::CrossSeedAsker;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::settings::model::{CrossSeedMatch, CrossSeedingRefusal};
use weaver_server_core::torrents::model::{CrossSeedOrigin, CrossSeedSourceKind, LinkKind};
use weaver_server_core::torrents::service::cross_seed::{
    CrossSeedOutcome, CrossSeedProof, CrossSeedRefusal, CrossSeedStart, CrossSeeded, ListedSnatch,
    MatchRefusal, PlaceRefusal, Proof, ProofRefusal, Reached, ReadCause, SnatchDecision,
    SnatchPlace, SnatchState, Unseen, WouldBeCrossSeed,
};
use weaver_server_core::torrents::service::listing::Shown;
use weaver_server_core::torrents::service::{AddError, AddRefused, AddSource, StateFault};

use super::mutation::{add_error, torrent_source};
use super::query::{DEFAULT_TORRENT_PAGE, MAX_TORRENT_PAGE};
use super::types::{TorrentGql, TorrentSourceInput};
use super::{MagnetShare, refuse_detail_only, service, shown_of};
use crate::auth::{graphql_error, invalid_input};
use crate::jobs::types::ms_to_datetime;
use crate::observability::state_error;
use crate::refusal_code::RefusalCode;
use crate::settings::types::TorrentCrossSeedMatchGql;

/// What asked for a torrent to be made from another's files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedOrigin")]
pub enum CrossSeedOriginGql {
    /// The operator, or an app that added it.
    Operator,
    /// An RSS feed, by a rule with the `MATCH` action.
    Feed,
    /// A search source, by a search of it.
    Search,
    /// A program that announced a release to `POST /api/announce`.
    Announce,
}

impl From<CrossSeedOrigin> for CrossSeedOriginGql {
    fn from(origin: CrossSeedOrigin) -> Self {
        match origin {
            CrossSeedOrigin::Operator => Self::Operator,
            CrossSeedOrigin::Feed => Self::Feed,
            CrossSeedOrigin::Search => Self::Search,
            CrossSeedOrigin::Announce => Self::Announce,
        }
    }
}

/// What a cross-seed's files were made from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSourceKind")]
pub enum CrossSeedSourceKindGql {
    /// Another torrent's files.
    Torrent,
    /// The files a finished Usenet job delivered.
    Usenet,
}

impl From<CrossSeedSourceKind> for CrossSeedSourceKindGql {
    fn from(kind: CrossSeedSourceKind) -> Self {
        match kind {
            CrossSeedSourceKind::Torrent => Self::Torrent,
            CrossSeedSourceKind::Usenet => Self::Usenet,
        }
    }
}

/// How a cross-seed's files were made from another torrent's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedLink")]
pub enum CrossSeedLinkGql {
    /// Files of their own that share blocks until one is written.
    Cloned,
    /// The other torrent's very files under other names.
    HardLinked,
    /// The other torrent's files, or hard links of them, once; copied since
    /// by a move.
    Copied,
    /// The other torrent's files, where they are and as they are named.
    InPlace,
}

impl From<LinkKind> for CrossSeedLinkGql {
    fn from(link: LinkKind) -> Self {
        match link {
            LinkKind::Cloned => Self::Cloned,
            LinkKind::HardLinked => Self::HardLinked,
            LinkKind::Copied => Self::Copied,
            LinkKind::InPlace => Self::InPlace,
        }
    }
}

fn bad_cursor() -> graphql_turbo::Error {
    graphql_error(
        RefusalCode::CursorInvalid,
        "the cursor is not one of this list's",
    )
}

// The parts of a cursor of the list `kind`.
fn cursor_parts<const N: usize>(cursor: &str, kind: &str) -> Result<[String; N]> {
    let decoded = URL_SAFE_NO_PAD.decode(cursor).map_err(|_| bad_cursor())?;
    let decoded = String::from_utf8(decoded).map_err(|_| bad_cursor())?;
    let mut parts = decoded.split(':').map(str::to_owned);
    if parts.next().as_deref() != Some(kind) {
        return Err(bad_cursor());
    }
    let parts: Vec<_> = parts.collect();
    parts.try_into().map_err(|_| bad_cursor())
}

fn snatch_cursor(place: &SnatchPlace) -> String {
    let SnatchPlace {
        at,
        origin,
        origin_id,
        guid_hash,
    } = place;
    let guid_hash = hex::encode(guid_hash);
    URL_SAFE_NO_PAD.encode(format!(
        "{SNATCH_CURSOR}:{at}:{origin}:{origin_id}:{guid_hash}"
    ))
}

fn snatch_place(cursor: &str) -> Result<SnatchPlace> {
    let [at, origin, origin_id, guid_hash] = cursor_parts(cursor, SNATCH_CURSOR)?;
    Ok(SnatchPlace {
        at: at.parse().map_err(|_| bad_cursor())?,
        origin,
        origin_id: origin_id.parse().map_err(|_| bad_cursor())?,
        guid_hash: hex::decode(guid_hash).map_err(|_| bad_cursor())?,
    })
}

const MADE_CURSOR: &str = "cross";
const SNATCH_CURSOR: &str = "snatch";

fn page_limit(first: Option<u32>) -> usize {
    first
        .map_or(DEFAULT_TORRENT_PAGE, |first| first as usize)
        .min(MAX_TORRENT_PAGE)
}

struct Made {
    items: Vec<TorrentGql>,
    next_cursor: Option<String>,
}

/// One page of the cross-seeds made from a torrent's files.
pub struct CrossSeedPageGql {
    source: JobId,
    after: Option<JobId>,
    limit: usize,
    shown: Shown,
    // Shared by the items and the next cursor.
    made: tokio::sync::OnceCell<Made>,
}

// What a page of cross-seeds is read for.
crate::selected_field::selected_fields! {
    CrossSeedPageField of "CrossSeedPage" {
        Items => "items",
    }
}

impl CrossSeedPageGql {
    pub(super) fn of(
        ctx: &Context<'_>,
        source: u64,
        first: Option<u32>,
        after: Option<&str>,
    ) -> Result<Self> {
        let field = CrossSeedPageField::Items.within(&ctx.look_ahead());
        refuse_detail_only(&field, "crossSeeds")?;
        let after = after
            .map(|cursor| {
                let [job_id] = cursor_parts(cursor, MADE_CURSOR)?;
                job_id.parse().map(JobId).map_err(|_| bad_cursor())
            })
            .transpose()?;
        Ok(Self {
            source: JobId(source),
            after,
            limit: page_limit(first),
            shown: shown_of(&field),
            made: tokio::sync::OnceCell::new(),
        })
    }

    // One torrent past the page is read to know whether there is a next.
    async fn made(&self, ctx: &Context<'_>) -> Result<&Made> {
        self.made
            .get_or_try_init(|| async {
                let service = service(ctx)?;
                if self.limit == 0 {
                    return Ok(Made {
                        items: Vec::new(),
                        next_cursor: None,
                    });
                }
                let mut ids = service
                    .cross_seeds_of(self.source, self.after, self.limit + 1)
                    .await
                    .map_err(state_error)?;
                let more = ids.len() > self.limit;
                ids.truncate(self.limit);
                let next_cursor = ids
                    .last()
                    .filter(|_| more)
                    .map(|last| URL_SAFE_NO_PAD.encode(format!("{MADE_CURSOR}:{}", last.0)));
                let items = service
                    .views_of(ids, self.shown)
                    .await
                    .into_iter()
                    .map(|(view, one_file)| TorrentGql::of(view, one_file))
                    .collect();
                Ok(Made { items, next_cursor })
            })
            .await
    }
}

/// One page of the cross-seeds made from a torrent's files.
#[Object(name = "CrossSeedPage")]
impl CrossSeedPageGql {
    /// The page's torrents, by job id.
    async fn items(&self, ctx: &Context<'_>) -> Result<Vec<TorrentGql>> {
        let mut items = self.made(ctx).await?.items.clone();
        MagnetShare::share(&mut items, &ctx.look_ahead());
        Ok(items)
    }

    /// The `after` of the next page; null on the last.
    async fn next_cursor(&self, ctx: &Context<'_>) -> Result<Option<&str>> {
        Ok(self.made(ctx).await?.next_cursor.as_deref())
    }

    /// How many there are in all: counted only when selected.
    async fn total_count(&self, ctx: &Context<'_>) -> Result<u64> {
        service(ctx)?
            .count_cross_seeds_of(self.source)
            .await
            .map_err(state_error)
    }
}

/// How far the fetch of an item's .torrent is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSnatchState")]
pub enum CrossSeedSnatchStateGql {
    /// Asked for, or about to be.
    Fetching,
    /// It came, and is never asked for again.
    Fetched,
    /// It did not come, and is asked for again after a wait.
    Failed,
    /// It did not come in three requests, and is not asked for again.
    GaveUp,
    /// Never asked for: `decision` says why.
    Skipped,
    /// One this version does not know.
    Unknown,
}

impl From<SnatchState> for CrossSeedSnatchStateGql {
    fn from(state: SnatchState) -> Self {
        match state {
            SnatchState::Fetching => Self::Fetching,
            SnatchState::Fetched => Self::Fetched,
            SnatchState::Failed => Self::Failed,
            SnatchState::GaveUp => Self::GaveUp,
            SnatchState::Skipped => Self::Skipped,
            SnatchState::Unknown => Self::Unknown,
        }
    }
}

/// What came of an item a cross-seed was asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSnatchDecision")]
pub enum CrossSeedSnatchDecisionGql {
    /// It was added as a cross-seed.
    Added,
    /// It was added lacking a little, which it downloads once it is checked.
    AddedPartly,
    /// It was added lacking more than it downloads unasked: it waits to be
    /// resumed.
    AddedWaiting,
    /// A dry run: it would be added as a cross-seed. Nothing was placed on the
    /// disk or added.
    WouldAdd,
    /// A dry run: it would be added lacking a little, which it would download
    /// once checked.
    WouldAddPartly,
    /// A dry run: it would be added lacking more than it downloads unasked.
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
    /// Its .torrent is kept, and does not open with this instance's key.
    Unreadable,
    /// Its .torrent is larger than one may be.
    TooLarge,
    /// The item says no size.
    NoSize,
    /// What it waited for never came while its .torrent was kept.
    Expired,
    /// One this version does not know.
    Unknown,
}

impl From<SnatchDecision> for CrossSeedSnatchDecisionGql {
    fn from(decision: SnatchDecision) -> Self {
        match decision {
            SnatchDecision::Added => Self::Added,
            SnatchDecision::AddedPartly => Self::AddedPartly,
            SnatchDecision::AddedWaiting => Self::AddedWaiting,
            SnatchDecision::WouldAdd => Self::WouldAdd,
            SnatchDecision::WouldAddPartly => Self::WouldAddPartly,
            SnatchDecision::WouldAddWaiting => Self::WouldAddWaiting,
            SnatchDecision::AlreadyHeld => Self::AlreadyHeld,
            SnatchDecision::NoSizeAlike => Self::NoSizeAlike,
            SnatchDecision::NothingAlike => Self::NothingAlike,
            SnatchDecision::NoMatch => Self::NoMatch,
            SnatchDecision::TooMuchMissing => Self::TooMuchMissing,
            SnatchDecision::NotProven => Self::NotProven,
            SnatchDecision::NotPlaced => Self::NotPlaced,
            SnatchDecision::PathTaken => Self::PathTaken,
            SnatchDecision::SharedPiece => Self::SharedPiece,
            SnatchDecision::NotAdmitted => Self::NotAdmitted,
            SnatchDecision::FetchFailed => Self::FetchFailed,
            SnatchDecision::NotATorrent => Self::NotATorrent,
            SnatchDecision::Unreadable => Self::Unreadable,
            SnatchDecision::TooLarge => Self::TooLarge,
            SnatchDecision::NoSize => Self::NoSize,
            SnatchDecision::Expired => Self::Expired,
            SnatchDecision::Unknown => Self::Unknown,
        }
    }
}

/// One item a cross-seed was asked for.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "CrossSeedSnatch")]
pub struct CrossSeedSnatchGql {
    /// How far the fetch of its .torrent is.
    pub state: CrossSeedSnatchStateGql,
    /// What came of it; null until that is known.
    pub decision: Option<CrossSeedSnatchDecisionGql>,
    /// When it last moved.
    pub at: DateTime<Utc>,
    /// What asked for it.
    pub origin: Option<CrossSeedOriginGql>,
    /// The RSS feed that asked for it; null for one no feed did.
    pub feed_id: Option<u32>,
    /// The search source whose search found it; null for one none did.
    pub search_source_id: Option<u32>,
    /// How many times its .torrent was asked for.
    pub attempts: u32,
    /// From when on it may be asked for or looked at again; null when it is
    /// not to be, or its .torrent came.
    pub next_attempt_at: Option<DateTime<Utc>>,
    /// The torrent added for it; null for none, or one removed since.
    pub made_job_id: Option<u64>,
    /// What that torrent's files were made from; null when there is none.
    pub source_kind: Option<CrossSeedSourceKindGql>,
    /// The job id of the torrent or the Usenet job they were made from; null
    /// once that is gone, and when there is none.
    pub source_job_id: Option<u64>,
}

impl From<&ListedSnatch> for CrossSeedSnatchGql {
    fn from(listed: &ListedSnatch) -> Self {
        Self {
            state: listed.snatch.state.into(),
            decision: listed.snatch.decision.map(Into::into),
            at: ms_to_datetime(listed.snatch.at.saturating_mul(1_000)),
            origin: listed.origin.map(Into::into),
            feed_id: match listed.origin {
                Some(CrossSeedOrigin::Feed) => Some(listed.origin_id),
                Some(
                    CrossSeedOrigin::Operator | CrossSeedOrigin::Search | CrossSeedOrigin::Announce,
                )
                | None => None,
            },
            search_source_id: match listed.origin {
                Some(CrossSeedOrigin::Search) => Some(listed.origin_id),
                Some(
                    CrossSeedOrigin::Operator | CrossSeedOrigin::Feed | CrossSeedOrigin::Announce,
                )
                | None => None,
            },
            attempts: listed.snatch.attempts,
            next_attempt_at: listed
                .snatch
                .next_attempt_at
                .map(|at| ms_to_datetime(at.saturating_mul(1_000))),
            made_job_id: listed.made.map(|made| made.0),
            source_kind: listed.source_kind.map(Into::into),
            source_job_id: listed.source.map(|source| source.0),
        }
    }
}

/// One page of the items cross-seeds were asked for.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "CrossSeedSnatchPage")]
pub struct CrossSeedSnatchPageGql {
    /// The page's items, the one that moved last first.
    pub items: Vec<CrossSeedSnatchGql>,
    /// The `after` of the next page; null on the last.
    pub next_cursor: Option<String>,
}

pub(super) async fn snatch_page(
    ctx: &Context<'_>,
    first: Option<u32>,
    after: Option<&str>,
) -> Result<CrossSeedSnatchPageGql> {
    let limit = page_limit(first);
    let after = after.map(snatch_place).transpose()?;
    if limit == 0 {
        return Ok(CrossSeedSnatchPageGql {
            items: Vec::new(),
            next_cursor: None,
        });
    }
    let mut rows = service(ctx)?
        .cross_seed_snatches(after, limit + 1)
        .await
        .map_err(state_error)?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = rows
        .last()
        .filter(|_| more)
        .map(|last| snatch_cursor(&last.place));
    Ok(CrossSeedSnatchPageGql {
        items: rows.iter().map(Into::into).collect(),
        next_cursor,
    })
}

/// A cross-seed's metainfo: exactly one of base64 or an upload.
#[derive(Debug, OneofObject)]
#[graphql(name = "CrossSeedSourceInput")]
pub enum CrossSeedSourceInput {
    /// Its metainfo file, base64.
    MetainfoBase64(String),
    /// Its metainfo file, uploaded.
    MetainfoUpload(Upload),
}

/// A torrent to add as a cross-seed.
#[derive(InputObject)]
#[graphql(name = "SubmitCrossSeedInput")]
pub struct SubmitCrossSeedInputGql {
    /// Where it comes from.
    pub source: CrossSeedSourceInput,
    /// How its files are matched to those of a torrent here; absent is as
    /// `TorrentSettings.crossSeedMatch` says.
    pub match_mode: Option<TorrentCrossSeedMatchGql>,
}

/// How a cross-seed's files were proven to be its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedProof")]
pub enum CrossSeedProofGql {
    /// Both torrents give each file the same hash.
    ByRoot,
    /// Both torrents give every piece the same hash.
    ByPieceHashes,
    /// Pieces of each file were read and checked.
    ByReading,
    /// By the check of every piece it begins with, as every cross-seed of a
    /// Usenet job is: nothing is announced or seeded before that ends.
    ByFullCheck,
}

impl From<CrossSeedProof> for CrossSeedProofGql {
    fn from(proof: CrossSeedProof) -> Self {
        match proof {
            CrossSeedProof::Before(Proof::ByRoot) => Self::ByRoot,
            CrossSeedProof::Before(Proof::ByPieceHashes) => Self::ByPieceHashes,
            CrossSeedProof::Before(Proof::ByReading { .. }) => Self::ByReading,
            CrossSeedProof::ByFullCheck => Self::ByFullCheck,
        }
    }
}

/// What a cross-seed that was added does first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedStart")]
pub enum CrossSeedStartGql {
    /// It lacks nothing, and seeds.
    Seeds,
    /// It lacks nothing. Every piece is checked, then it seeds.
    Checks,
    /// It is checked, then downloads `bytesLeft` by itself.
    Downloads,
    /// It is checked, then waits to be resumed: `bytesLeft` is more than one
    /// downloads unasked.
    Waits,
}

/// A cross-seed that was added.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "CrossSeedAdded")]
pub struct CrossSeedAddedGql {
    /// Its job id.
    pub id: u64,
    /// Whether the files it seeds are a torrent's or a Usenet job's.
    pub source_kind: CrossSeedSourceKindGql,
    /// The job id of the torrent or the finished Usenet job whose files it
    /// seeds.
    pub source_id: u64,
    /// How its files were proven to be its own.
    pub proof: CrossSeedProofGql,
    /// How they were made from those.
    pub link: CrossSeedLinkGql,
    /// What it does first.
    pub start: CrossSeedStartGql,
    /// How many bytes it has to download: those of every piece a file its
    /// source lacks has a part in.
    pub bytes_left: u64,
}

impl From<CrossSeeded> for CrossSeedAddedGql {
    fn from(added: CrossSeeded) -> Self {
        let (start, bytes_left) = started(added.start);
        Self {
            id: added.job_id.0,
            source_kind: added.source_kind.into(),
            source_id: added.source.0,
            proof: added.proof.into(),
            link: added.link.into(),
            start,
            bytes_left,
        }
    }
}

// What it does first, and the bytes it has to download.
const fn started(start: CrossSeedStart) -> (CrossSeedStartGql, u64) {
    match start {
        CrossSeedStart::Seeds => (CrossSeedStartGql::Seeds, 0),
        CrossSeedStart::Checks => (CrossSeedStartGql::Checks, 0),
        CrossSeedStart::Fetches { left } => (CrossSeedStartGql::Downloads, left),
        CrossSeedStart::Waits { left } => (CrossSeedStartGql::Waits, left),
    }
}

/// A cross-seed that `TorrentSettings.crossSeedDryRun` kept from being added:
/// nothing was placed on the disk. Whether its files can be linked where they
/// would go is not known.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "CrossSeedWouldAdd")]
pub struct CrossSeedWouldAddGql {
    /// Whether the files it would seed are a torrent's or a Usenet job's.
    pub source_kind: CrossSeedSourceKindGql,
    /// The job id of the torrent or the finished Usenet job whose files it
    /// would seed.
    pub source_id: u64,
    /// How its files were proven to be its own, or would be.
    pub proof: CrossSeedProofGql,
    /// What it would do first.
    pub start: CrossSeedStartGql,
    /// How many bytes it would have to download.
    pub bytes_left: u64,
}

impl From<WouldBeCrossSeed> for CrossSeedWouldAddGql {
    fn from(would: WouldBeCrossSeed) -> Self {
        let (start, bytes_left) = started(would.start);
        Self {
            source_kind: would.source_kind.into(),
            source_id: would.source.0,
            proof: would.proof.into(),
            start,
            bytes_left,
        }
    }
}

/// The same torrent is here, and gained trackers of the one submitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "CrossSeedTrackersAdded")]
pub struct CrossSeedTrackersAddedGql {
    /// The job id of the torrent here.
    pub id: u64,
    /// How many trackers it gained.
    pub count: u32,
    /// How many more it did not gain, for being of another network than the
    /// one it is on: a torrent stays on I2P, or off it.
    pub left_out: u32,
}

/// The same torrent is here, and gained none of the trackers of the one
/// submitted: it lacks some, and those are of another network than the one
/// it is on. A torrent stays on I2P, or off it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "CrossSeedTrackersLeftOut")]
pub struct CrossSeedTrackersLeftOutGql {
    /// The job id of the torrent here.
    pub id: u64,
    /// How many trackers it did not gain.
    pub left_out: u32,
}

/// What a cross-seed was refused for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedRefusalCode")]
pub enum CrossSeedRefusalCodeGql {
    /// The torrent is here already, and has nothing to gain: every tracker
    /// submitted is one of its own, or it is private.
    AlreadyHeld,
    /// Torrents are turned off.
    TorrentsOff,
    /// It is no torrent file that can be read.
    Invalid,
    /// An ordinary add of the torrent would be refused.
    NotAdmitted,
    /// No torrent here has a file of its largest file's length.
    NothingAlike,
    /// None of the torrents looked at has its files, and not all of those
    /// here could be looked at yet. Asked for later, it may be added.
    NotAllSeen,
    /// No torrent here has all its files.
    NoMatch,
    /// A torrent here has files like its own, and they were not proven to
    /// be them.
    NotProven,
    /// Its files could not be made from the other torrent's.
    NotPlaced,
    /// This build has no cross-seeding: the torrent was not looked at.
    NotInBuild,
    /// Cross-seeding is off: the torrent was not looked at.
    CrossSeedingOff,
}

/// Why, under its `CrossSeedRefusalCode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedRefusalReason")]
pub enum CrossSeedRefusalReasonGql {
    /// `ALREADY_HELD`: `torrentId` is the same torrent.
    AlreadyHeld,
    /// `TORRENTS_OFF`: torrents are turned off in the settings.
    TorrentsOff,
    /// `INVALID`: the file could not be read as a torrent.
    NotATorrent,
    /// `NOT_ADMITTED`: it holds a file of a kind that is refused.
    ExecutableFile,
    /// `NOT_ADMITTED`: the torrent has no name.
    Unnamed,
    /// `NOT_ADMITTED`: the same torrent is still being removed, as
    /// `torrentId`.
    BeingRemoved,
    /// `NOT_ADMITTED`: files it would have are still being removed with
    /// `torrentId`.
    FilesBeingRemoved,
    /// `NOT_ADMITTED`: the same torrent, by its other hash, is `torrentId`.
    HeldByOtherHash,
    /// `NOT_ADMITTED`: it has no network route it can run on.
    NoNetwork,
    /// `NOT_ADMITTED`: it may not be saved where it would go.
    FolderNotAllowed,
    /// `NOTHING_ALIKE`: no file here is as long as its largest.
    NoFileAlike,
    /// `NOT_ALL_SEEN`: the files of the torrents here are still being
    /// indexed.
    FilesBeingIndexed,
    /// `NOT_ALL_SEEN`: a torrent that may have its files could not be read.
    TorrentUnread,
    /// `NO_MATCH`: `torrentId` has no file for `file`.
    FileUnmatched,
    /// `NO_MATCH`: `torrentId` is the same torrent.
    SameTorrent,
    /// `NO_MATCH`: it has no file to match.
    NoFiles,
    /// `NO_MATCH`: `torrentId` has none of its files.
    NothingPaired,
    /// `NO_MATCH`: `torrentId` lacks `missingBytes` of its `contentBytes`,
    /// more than a partial match allows.
    TooMuchMissing,
    /// `NOT_PROVEN`: `torrentId` was added as complete and has not been
    /// checked since. Rechecking it may let this one be added.
    SourceUnchecked,
    /// `NOT_PROVEN`: `torrentId` is not complete.
    SourceIncomplete,
    /// `NOT_PROVEN`: `torrentId` is not brought back yet since Weaver
    /// started, or could not be: resuming it may let this one be added.
    SourceNotRestored,
    /// `NOT_PROVEN`: piece `piece` does not match its hash.
    PieceMismatch,
    /// `NOT_PROVEN`: the two torrents give `file` different hashes.
    FileHashMismatch,
    /// `NOT_PROVEN`: nothing in either torrent can prove the files alike.
    CannotProve,
    /// `NOT_PROVEN` or `NOT_PLACED`: the file of `torrentId` matched to
    /// `file` is not on the disk.
    SourceFileMissing,
    /// `NOT_PROVEN`: the file matched to `file` is shorter than it should
    /// be.
    SourceFileTruncated,
    /// `NOT_PROVEN` or `NOT_PLACED`: the file matched to `file` leads
    /// outside its torrent's folder.
    SourceFileOutside,
    /// `NOT_PROVEN` or `NOT_PLACED`: `torrentId` keeps its files closed for
    /// now, as while they are moved.
    SourceFilesClosed,
    /// `NOT_PROVEN`: Weaver was stopping.
    ReadStopped,
    /// `NOT_PROVEN`: the file matched to `file` could not be read.
    ReadFailed,
    /// `NOT_PLACED`: the folder it would go in is there already.
    DestinationExists,
    /// `NOT_PLACED`: the folder it would go in is there already, and which
    /// torrent it is of could not be read just now.
    DestinationUnread,
    /// `NOT_PLACED`: the folder it would go in could not be made.
    FolderNotMade,
    /// `NOT_PLACED`: the disk can make no link from where the files are to
    /// where they would go.
    LinksNotSupported,
    /// `NOT_PLACED`: the file matched to `file` changed since it was
    /// matched.
    SourceFileChanged,
    /// `NOT_PLACED`: `file` has no path of its own inside the folder.
    PathNotUsable,
    /// `NOT_PLACED`: `file` has the same path as another of its files on the
    /// disk it would go on, as names that differ in letter case can.
    PathTaken,
    /// `NOT_PLACED`: `file` could not be linked.
    FileNotLinked,
    /// `NOT_PLACED`: `file`, which would be a hard link, shares a piece with
    /// `missingFile`, which is not here.
    SharedPiece,
    /// `NOT_IN_BUILD`: this build has no cross-seeding.
    NotInBuild,
    /// `CROSS_SEEDING_OFF`: the `crossSeedEnabled` setting is off.
    CrossSeedingOff,
}

/// A cross-seed that was refused. Nothing of it is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "CrossSeedRefusal")]
pub struct CrossSeedRefusalGql {
    /// What it was refused for.
    pub code: CrossSeedRefusalCodeGql,
    /// Why, under that code.
    pub reason: CrossSeedRefusalReasonGql,
    /// The torrent here the reason is about: the first one that was looked
    /// at, where several were.
    pub torrent_id: Option<u64>,
    /// The file the reason is about, by its index in the torrent refused.
    pub file: Option<u32>,
    /// The piece the reason is about, by its index in the torrent refused.
    pub piece: Option<u32>,
    /// The file no torrent here has, by its index in the torrent refused.
    pub missing_file: Option<u32>,
    /// How many bytes of its content `torrentId` lacks.
    pub missing_bytes: Option<u64>,
    /// How many bytes its content is.
    pub content_bytes: Option<u64>,
    /// Whether torrents here were left unlooked at, past the most one add
    /// looks at.
    pub more: bool,
}

impl CrossSeedRefusalGql {
    fn new(code: CrossSeedRefusalCodeGql, why: Why) -> Self {
        Self {
            code,
            reason: why.reason,
            torrent_id: None,
            file: why.file,
            piece: why.piece,
            missing_file: why.missing_file,
            missing_bytes: why.lacks.map(|(missing, _)| missing),
            content_bytes: why.lacks.map(|(_, content)| content),
            more: false,
        }
    }

    fn about(self, torrent: JobId) -> Self {
        Self {
            torrent_id: Some(torrent.0),
            ..self
        }
    }

    // The refusal as it is answered; one of the state it runs on is an
    // error, as it is for any add.
    fn of(refusal: CrossSeedRefusal) -> Result<Self> {
        use CrossSeedRefusalCodeGql as Code;
        use CrossSeedRefusalReasonGql as Reason;
        let admitted = |reason| Self::new(Code::NotAdmitted, Why::of(reason));
        Ok(match refusal {
            CrossSeedRefusal::AlreadyHeld(held)
            | CrossSeedRefusal::Add(AddError::Duplicate(held)) => {
                Self::new(Code::AlreadyHeld, Why::of(Reason::AlreadyHeld)).about(held)
            }
            CrossSeedRefusal::Add(AddError::Off) => {
                Self::new(Code::TorrentsOff, Why::of(Reason::TorrentsOff))
            }
            CrossSeedRefusal::Add(AddError::Invalid(_)) => {
                Self::new(Code::Invalid, Why::of(Reason::NotATorrent))
            }
            CrossSeedRefusal::Add(AddError::Refused(AddRefused::Executable(_))) => {
                admitted(Reason::ExecutableFile)
            }
            CrossSeedRefusal::Add(AddError::Refused(AddRefused::Unnamed)) => {
                admitted(Reason::Unnamed)
            }
            CrossSeedRefusal::Add(AddError::Refused(AddRefused::Removing(held))) => {
                admitted(Reason::BeingRemoved).about(held)
            }
            CrossSeedRefusal::Add(AddError::Refused(AddRefused::FilesLeaving(other))) => {
                admitted(Reason::FilesBeingRemoved).about(other)
            }
            CrossSeedRefusal::Add(AddError::EndedFor(held)) => {
                admitted(Reason::HeldByOtherHash).about(held)
            }
            CrossSeedRefusal::Add(AddError::NoNetwork(_)) => admitted(Reason::NoNetwork),
            CrossSeedRefusal::Add(AddError::Forbidden(_)) => admitted(Reason::FolderNotAllowed),
            CrossSeedRefusal::Add(error @ AddError::State(_)) => return Err(add_error(error)),
            CrossSeedRefusal::NothingAlike { more } => Self {
                more,
                ..Self::new(Code::NothingAlike, Why::of(Reason::NoFileAlike))
            },
            CrossSeedRefusal::NoMatch {
                source_job,
                refusal,
                more,
            } => Self {
                more,
                ..Self::new(Code::NoMatch, refusal.into()).about(source_job)
            },
            CrossSeedRefusal::NotProven {
                source_job,
                refusal,
                more,
            } => Self {
                more,
                ..Self::new(Code::NotProven, refusal.into()).about(source_job)
            },
            CrossSeedRefusal::NotPlaced {
                source_job,
                refusal,
                more,
            } => Self {
                more,
                ..Self::new(Code::NotPlaced, refusal.into()).about(source_job)
            },
            CrossSeedRefusal::NotAllSeen(unseen) => Self::new(
                Code::NotAllSeen,
                Why::of(match unseen {
                    Unseen::Indexing => Reason::FilesBeingIndexed,
                    Unseen::Unread => Reason::TorrentUnread,
                }),
            ),
            CrossSeedRefusal::NotRestored { source_job, .. } => {
                Self::new(Code::NotProven, Why::of(Reason::SourceNotRestored)).about(source_job)
            }
            CrossSeedRefusal::NoCrossSeeding(CrossSeedingRefusal::LeftOut) => {
                Self::new(Code::NotInBuild, Why::of(Reason::NotInBuild))
            }
            CrossSeedRefusal::NoCrossSeeding(CrossSeedingRefusal::Off) => {
                Self::new(Code::CrossSeedingOff, Why::of(Reason::CrossSeedingOff))
            }
            CrossSeedRefusal::Failed(cause) => {
                return Err(add_error(AddError::State(StateFault::CrossSeed(cause))));
            }
        })
    }
}

// A reason, with what it is about.
struct Why {
    reason: CrossSeedRefusalReasonGql,
    file: Option<u32>,
    piece: Option<u32>,
    missing_file: Option<u32>,
    // The bytes of content missing, and of all of it.
    lacks: Option<(u64, u64)>,
}

impl Why {
    fn of(reason: CrossSeedRefusalReasonGql) -> Self {
        Self {
            reason,
            file: None,
            piece: None,
            missing_file: None,
            lacks: None,
        }
    }

    fn file(reason: CrossSeedRefusalReasonGql, file: u32) -> Self {
        Self {
            file: Some(file),
            ..Self::of(reason)
        }
    }
}

impl From<MatchRefusal> for Why {
    fn from(refusal: MatchRefusal) -> Self {
        use CrossSeedRefusalReasonGql as Reason;
        match refusal {
            MatchRefusal::NoPartner { file } => Self::file(Reason::FileUnmatched, file),
            MatchRefusal::SameInfoHash => Self::of(Reason::SameTorrent),
            MatchRefusal::NoFiles => Self::of(Reason::NoFiles),
            MatchRefusal::NothingPaired => Self::of(Reason::NothingPaired),
            MatchRefusal::TooMuchMissing { missing, total } => Self {
                lacks: Some((missing, total)),
                ..Self::of(Reason::TooMuchMissing)
            },
        }
    }
}

impl From<ProofRefusal> for Why {
    fn from(refusal: ProofRefusal) -> Self {
        use CrossSeedRefusalReasonGql as Reason;
        match refusal {
            ProofRefusal::SeedModeUnchecked => Self::of(Reason::SourceUnchecked),
            ProofRefusal::Incomplete => Self::of(Reason::SourceIncomplete),
            ProofRefusal::Mismatch { piece } => Self {
                piece: Some(piece),
                ..Self::of(Reason::PieceMismatch)
            },
            ProofRefusal::RootsDiffer { file } => Self::file(Reason::FileHashMismatch, file),
            ProofRefusal::Unproven => Self::of(Reason::CannotProve),
            ProofRefusal::FileMissing { file } => Self::file(Reason::SourceFileMissing, file),
            ProofRefusal::Read { file, cause } => {
                let reason = match cause {
                    ReadCause::Missing => Reason::SourceFileMissing,
                    ReadCause::Truncated => Reason::SourceFileTruncated,
                    ReadCause::Outside => Reason::SourceFileOutside,
                    ReadCause::Shut => Reason::SourceFilesClosed,
                    ReadCause::Stopped => Reason::ReadStopped,
                    ReadCause::Io(_) => Reason::ReadFailed,
                };
                Self::file(reason, file)
            }
        }
    }
}

impl From<PlaceRefusal> for Why {
    fn from(refusal: PlaceRefusal) -> Self {
        use CrossSeedRefusalReasonGql as Reason;
        match refusal {
            PlaceRefusal::DestinationExists => Self::of(Reason::DestinationExists),
            PlaceRefusal::BeingPlaced | PlaceRefusal::OwnerUnread => {
                Self::of(Reason::DestinationUnread)
            }
            PlaceRefusal::Folder(_) => Self::of(Reason::FolderNotMade),
            PlaceRefusal::NoLink => Self::of(Reason::LinksNotSupported),
            PlaceRefusal::SourceClosed => Self::of(Reason::SourceFilesClosed),
            PlaceRefusal::SourceMissing { file } => Self::file(Reason::SourceFileMissing, file),
            PlaceRefusal::SourceOutside { file } => Self::file(Reason::SourceFileOutside, file),
            PlaceRefusal::SourceChanged { file } => Self::file(Reason::SourceFileChanged, file),
            PlaceRefusal::Path { file } => Self::file(Reason::PathNotUsable, file),
            PlaceRefusal::PathTaken { file } => Self::file(Reason::PathTaken, file),
            PlaceRefusal::File { file, .. } => Self::file(Reason::FileNotLinked, file),
            PlaceRefusal::SharedPiece { linked, missing } => Self {
                missing_file: Some(missing),
                ..Self::file(Reason::SharedPiece, linked)
            },
        }
    }
}

/// What an add of a cross-seed answers: exactly one of the five.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "SubmitCrossSeedResult")]
pub struct SubmitCrossSeedResultGql {
    /// The cross-seed, when it was added.
    pub added: Option<CrossSeedAddedGql>,
    /// The cross-seed it would be, when a dry run added nothing.
    pub would_add: Option<CrossSeedWouldAddGql>,
    /// The torrent already here, when it gained trackers instead.
    pub trackers_added: Option<CrossSeedTrackersAddedGql>,
    /// The torrent already here, when every tracker it lacks was left out.
    pub trackers_left_out: Option<CrossSeedTrackersLeftOutGql>,
    /// Why it was not, when it was refused.
    pub refusal: Option<CrossSeedRefusalGql>,
}

pub(super) async fn submit(
    ctx: &Context<'_>,
    input: SubmitCrossSeedInputGql,
) -> Result<SubmitCrossSeedResultGql> {
    let service = service(ctx)?;
    let mut result = SubmitCrossSeedResultGql {
        added: None,
        would_add: None,
        trackers_added: None,
        trackers_left_out: None,
        refusal: None,
    };
    if let Err(refusal) = service.may_cross_seed() {
        result.refusal = Some(CrossSeedRefusalGql::of(refusal)?);
        return Ok(result);
    }
    let source = match input.source {
        CrossSeedSourceInput::MetainfoBase64(encoded) => {
            TorrentSourceInput::MetainfoBase64(encoded)
        }
        CrossSeedSourceInput::MetainfoUpload(upload) => TorrentSourceInput::MetainfoUpload(upload),
    };
    let AddSource::Metainfo(metainfo) = torrent_source(ctx, source).await? else {
        return Err(invalid_input("a cross-seed is added from a torrent file"));
    };
    let matched = input.match_mode.map(CrossSeedMatch::from);
    let asked = service
        .cross_seed_asked(
            metainfo,
            matched,
            CrossSeedAsker::OPERATOR,
            Reached::default(),
        )
        .await;
    let counted = |count| u32::try_from(count).unwrap_or(u32::MAX);
    match asked.came {
        Ok(CrossSeedOutcome::Added(added)) => result.added = Some(added.into()),
        Ok(CrossSeedOutcome::WouldAdd(would)) => result.would_add = Some(would.into()),
        Ok(CrossSeedOutcome::TrackersAdded {
            job_id,
            count,
            left_out,
        }) => {
            result.trackers_added = Some(CrossSeedTrackersAddedGql {
                id: job_id.0,
                count: counted(count),
                left_out: counted(left_out),
            });
        }
        Ok(CrossSeedOutcome::TrackersLeftOut { job_id, left_out }) => {
            result.trackers_left_out = Some(CrossSeedTrackersLeftOutGql {
                id: job_id.0,
                left_out: counted(left_out),
            });
        }
        Err(refusal) => result.refusal = Some(CrossSeedRefusalGql::of(refusal)?),
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use weaver_server_db::persistence::StoreFault;

    use super::*;
    use CrossSeedRefusalCodeGql as Code;
    use CrossSeedRefusalReasonGql as Reason;

    fn refused(refusal: CrossSeedRefusal) -> CrossSeedRefusalGql {
        CrossSeedRefusalGql::of(refusal).expect("a refusal, not an error")
    }

    #[test]
    fn each_family_of_refusals_has_a_code_of_its_own() {
        let source_job = JobId(7);
        let families = [
            (CrossSeedRefusal::AlreadyHeld(source_job), Code::AlreadyHeld),
            (CrossSeedRefusal::Add(AddError::Off), Code::TorrentsOff),
            (
                CrossSeedRefusal::Add(AddError::Invalid("cut short".into())),
                Code::Invalid,
            ),
            (
                CrossSeedRefusal::Add(AddError::NoNetwork("no route".into())),
                Code::NotAdmitted,
            ),
            (
                CrossSeedRefusal::NothingAlike { more: false },
                Code::NothingAlike,
            ),
            (
                CrossSeedRefusal::NoMatch {
                    source_job,
                    refusal: MatchRefusal::NoFiles,
                    more: false,
                },
                Code::NoMatch,
            ),
            (
                CrossSeedRefusal::NotProven {
                    source_job,
                    refusal: ProofRefusal::Unproven,
                    more: false,
                },
                Code::NotProven,
            ),
            (
                CrossSeedRefusal::NotPlaced {
                    source_job,
                    refusal: PlaceRefusal::NoLink,
                    more: false,
                },
                Code::NotPlaced,
            ),
            (
                CrossSeedRefusal::NotAllSeen(Unseen::Indexing),
                Code::NotAllSeen,
            ),
            (
                CrossSeedRefusal::NoCrossSeeding(CrossSeedingRefusal::LeftOut),
                Code::NotInBuild,
            ),
            (
                CrossSeedRefusal::NoCrossSeeding(CrossSeedingRefusal::Off),
                Code::CrossSeedingOff,
            ),
        ];
        let mut codes = Vec::new();
        for (refusal, code) in families {
            assert_eq!(refused(refusal).code, code);
            assert!(!codes.contains(&code), "{code:?} names two families");
            codes.push(code);
        }
    }

    // What an ordinary add is refused for is told apart by reason.
    #[test]
    fn an_add_refused_says_which_of_the_rules_refused_it() {
        let held = JobId(9);
        let reasons = [
            (
                AddError::Refused(AddRefused::Executable("setup.exe".into())),
                Reason::ExecutableFile,
                None,
            ),
            (
                AddError::Refused(AddRefused::Unnamed),
                Reason::Unnamed,
                None,
            ),
            (
                AddError::Refused(AddRefused::Removing(held)),
                Reason::BeingRemoved,
                Some(9),
            ),
            (AddError::EndedFor(held), Reason::HeldByOtherHash, Some(9)),
            (AddError::NoNetwork(
                    weaver_server_core::torrents::service::cause::NoNetworkCause::NeedsDht,
                ), Reason::NoNetwork, None),
            (
                AddError::Forbidden(
                    weaver_server_core::torrents::service::cause::ForbiddenCause::OutsideSaveFolders,
                ),
                Reason::FolderNotAllowed,
                None,
            ),
        ];
        for (error, reason, torrent_id) in reasons {
            let refusal = refused(CrossSeedRefusal::Add(error));
            assert_eq!(
                (refusal.code, refusal.reason, refusal.torrent_id),
                (Code::NotAdmitted, reason, torrent_id)
            );
        }
        assert!(
            CrossSeedRefusalGql::of(CrossSeedRefusal::Add(AddError::State(
                weaver_server_core::StateError::Database(StoreFault::injected("locked")).into()
            )))
            .is_err(),
            "a failure of the state is an error, as for any add"
        );
    }

    #[test]
    fn a_refusal_names_the_file_and_the_piece_it_is_about() {
        let source_job = JobId(7);
        let read = |cause| {
            refused(CrossSeedRefusal::NotProven {
                source_job,
                refusal: ProofRefusal::Read { file: 3, cause },
                more: true,
            })
        };
        let missing = read(ReadCause::Missing);
        assert_eq!(missing.reason, Reason::SourceFileMissing);
        assert_eq!(
            (missing.file, missing.piece, missing.more),
            (Some(3), None, true)
        );
        assert_eq!(
            read(ReadCause::Truncated).reason,
            Reason::SourceFileTruncated
        );
        assert_eq!(
            read(ReadCause::Io(std::io::ErrorKind::Other)).reason,
            Reason::ReadFailed
        );
        let mismatch = refused(CrossSeedRefusal::NotProven {
            source_job,
            refusal: ProofRefusal::Mismatch { piece: 12 },
            more: false,
        });
        assert_eq!(
            (mismatch.reason, mismatch.file, mismatch.piece),
            (Reason::PieceMismatch, None, Some(12))
        );
        assert_eq!(mismatch.torrent_id, Some(7));
        let unpaired = refused(CrossSeedRefusal::NoMatch {
            source_job,
            refusal: MatchRefusal::NoPartner { file: 1 },
            more: false,
        });
        assert_eq!(
            (unpaired.reason, unpaired.file),
            (Reason::FileUnmatched, Some(1))
        );
    }

    // One whose folder is of a torrent that could not be read is told from
    // one whose folder is another's: only the first may go in later.
    #[test]
    fn what_could_not_be_read_has_a_reason_of_its_own() {
        let placed = |refusal| {
            refused(CrossSeedRefusal::NotPlaced {
                source_job: JobId(7),
                refusal,
                more: false,
            })
            .reason
        };
        assert_eq!(
            placed(PlaceRefusal::DestinationExists),
            Reason::DestinationExists
        );
        assert_eq!(placed(PlaceRefusal::OwnerUnread), Reason::DestinationUnread);
        let unseen = |unseen| refused(CrossSeedRefusal::NotAllSeen(unseen)).reason;
        assert_eq!(unseen(Unseen::Indexing), Reason::FilesBeingIndexed);
        assert_eq!(unseen(Unseen::Unread), Reason::TorrentUnread);
    }

    #[test]
    fn a_partial_match_refused_says_what_it_lacks() {
        let source_job = JobId(7);
        let over = refused(CrossSeedRefusal::NoMatch {
            source_job,
            refusal: MatchRefusal::TooMuchMissing {
                missing: 30,
                total: 1_000,
            },
            more: false,
        });
        assert_eq!(
            (over.code, over.reason),
            (Code::NoMatch, Reason::TooMuchMissing)
        );
        assert_eq!(
            (over.missing_bytes, over.content_bytes, over.missing_file),
            (Some(30), Some(1_000), None)
        );
        let shared = refused(CrossSeedRefusal::NotPlaced {
            source_job,
            refusal: PlaceRefusal::SharedPiece {
                linked: 2,
                missing: 3,
            },
            more: true,
        });
        assert!(shared.more);
        assert_eq!(
            (shared.code, shared.reason),
            (Code::NotPlaced, Reason::SharedPiece)
        );
        assert_eq!(
            (shared.file, shared.missing_file, shared.missing_bytes),
            (Some(2), Some(3), None)
        );
        let unpaired = refused(CrossSeedRefusal::NoMatch {
            source_job,
            refusal: MatchRefusal::NothingPaired,
            more: false,
        });
        assert_eq!(unpaired.reason, Reason::NothingPaired);
    }

    #[test]
    fn a_cross_seed_added_says_what_it_does_first() {
        let starts = [
            (CrossSeedStart::Seeds, CrossSeedStartGql::Seeds, 0),
            (CrossSeedStart::Checks, CrossSeedStartGql::Checks, 0),
            (
                CrossSeedStart::Fetches { left: 40 },
                CrossSeedStartGql::Downloads,
                40,
            ),
            (
                CrossSeedStart::Waits { left: 50 },
                CrossSeedStartGql::Waits,
                50,
            ),
        ];
        for (start, told, left) in starts {
            let added = CrossSeedAddedGql::from(CrossSeeded {
                job_id: JobId(8),
                source_kind: CrossSeedSourceKind::Torrent,
                source: JobId(7),
                proof: CrossSeedProof::Before(Proof::ByReading { pieces: 3 }),
                link: LinkKind::HardLinked,
                start,
            });
            assert_eq!((added.start, added.bytes_left), (told, left));
        }
    }

    #[test]
    fn a_cursor_of_another_list_is_refused() {
        let place = SnatchPlace {
            at: 5,
            origin: "feed".to_owned(),
            origin_id: 1,
            guid_hash: vec![7; 32],
        };
        let cursor = snatch_cursor(&place);
        assert_eq!(snatch_place(&cursor).unwrap(), place);
        assert!(cursor_parts::<4>(&cursor, MADE_CURSOR).is_err());
        for refused in [
            "cross:5",
            "snatch:5:1",
            "snatch:x:feed:1:07",
            "snatch:5:feed:1:0x",
        ] {
            assert!(snatch_place(&URL_SAFE_NO_PAD.encode(refused)).is_err());
        }
        assert!(snatch_place("%%").is_err());
    }
}
