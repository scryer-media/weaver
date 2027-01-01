// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A cross-seed added: a torrent of files another torrent here has, or a
// finished Usenet job delivered, seeded from links to them, or where they are
// when they are a torrent's, the disk makes no link and it lacks none. Its
// files are found, paired, proven and linked before
// it is a torrent at all, so nothing of one that comes to nothing reaches a
// tracker or a peer.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use weaver_server_cross_seed::lookup::find;
use weaver_server_cross_seed::matcher::{self, Decision, Mode, Pairing};
use weaver_server_cross_seed::prover::{self, SearcheeState};
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_disk::operations::disk::name_rules;
use weaver_server_disk::store::Location;
use weaver_server_settings::categories::CategoryConfig;
use weaver_server_settings::categories::model::completion_parent;
use weaver_server_torrent_store::torrents::cross_place::{
    self, InPlace, Links, OnMount, Placement, ToPlace, tracker_dir,
};
use weaver_server_torrent_store::torrents::cross_seed::{
    Alike, CrossSeedQueries, SourceRefusal, StoredTorrents, ToProve, alike as stored_alike,
};
use weaver_server_torrent_store::torrents::file_index::TorrentFileIndexQueries;
use weaver_server_torrent_store::torrents::files::Files;
use weaver_server_torrent_store::torrents::layout::{PieceFile, PieceLayout};
use weaver_server_torrent_store::torrents::metainfo::names_under;
#[cfg(not(any(test, feature = "test-support")))]
use weaver_server_torrent_store::torrents::snapshot::BetweenReads;
use weaver_server_torrent_store::torrents::snatches::{CrossSeedSnatches, SnatchMade};
use weaver_server_torrent_store::torrents::usenet_sources::{UsenetLookup, UsenetSourceQueries};
use weaver_torrent::core::hash_id::InfoHashes;

use super::cause::AddInvalid;
use super::intake::{
    AddError, AddRequest, AddSource, AddedIn, Begins, Origin, Parsed, current_names, parse_off,
};
use super::listing::Shown;
use super::live::Live;
use super::retire::{held_at, held_tops};
use super::trackers::Merged;
use super::views::TorrentView;
use super::{ActionError, TorrentService};
use crate::StateError;
use crate::jobs::JobId;
use crate::jobs::class::{CrossSeedAsker, CrossSeedWait};
use crate::persistence::Database;
use crate::post_processing::facts::{CrossSeedAddedFacts, CrossSeedFailedFacts, CrossSeedStarted};
use crate::post_processing::hooks::cross_seed_failed;
use crate::post_processing::model::QueueEvent;
use crate::settings::model::{CrossSeedMatch, CrossSeedingRefusal};
use crate::torrents::admission;
use crate::torrents::model::{
    CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, KeptIntent, LinkKind, LinkedFiles, Renamed,
    TorrentIntent, TrackerEntry,
};
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::queries::TorrentsInternalQueries;
use crate::torrents::{TorrentRecord, TorrentSource};

pub use weaver_server_cross_seed::matcher::Refusal as MatchRefusal;
pub use weaver_server_cross_seed::prover::{Proof, ReadCause, Refusal as ProofRefusal};
pub use weaver_server_torrent_store::torrents::cross_place::Refusal as PlaceRefusal;
pub use weaver_server_torrent_store::torrents::cross_seed::Reached;
pub use weaver_server_torrent_store::torrents::snatches::{
    ListedSnatch, SnatchDecision, SnatchPlace, SnatchState,
};

/// How a cross-seed's files are known to be the ones its torrent lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossSeedProof {
    /// Against the source torrent's, before it was added.
    Before(Proof),
    /// By the check of every piece it begins with: nothing is announced and
    /// nothing is seeded until then.
    ByFullCheck,
}

/// A cross-seed added.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CrossSeeded {
    pub job_id: JobId,
    pub source_kind: CrossSeedSourceKind,
    /// The torrent or the finished Usenet job whose files it seeds.
    pub source: JobId,
    pub proof: CrossSeedProof,
    pub link: LinkKind,
    pub start: CrossSeedStart,
}

/// What a dry run would add as a cross-seed, had it placed anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WouldBeCrossSeed {
    pub source_kind: CrossSeedSourceKind,
    /// The torrent or the finished Usenet job whose files it would seed.
    pub source: JobId,
    pub proof: CrossSeedProof,
    pub start: CrossSeedStart,
}

// What came of a candidate a source here was found for.
enum Came {
    Added(CrossSeeded),
    Would(WouldBeCrossSeed),
}

/// What a cross-seed added does first. Bytes left are those of the pieces
/// that files its source lacks have a part in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossSeedStart {
    /// It lacks nothing, and seeds.
    Seeds,
    /// It lacks nothing. Every piece is checked, then it seeds.
    Checks,
    /// It is checked, then fetches what is left by itself.
    Fetches { left: u64 },
    /// It is checked, then waits for the operator to start it: more is left
    /// than one fetches unasked.
    Waits { left: u64 },
}

impl CrossSeedStart {
    /// Of a torrent matched but for `missing` files, with `left` to fetch,
    /// and `most` that one starts by itself with. One that lacks none is
    /// checked first when `full_check` says so.
    const fn of(missing: usize, left: u64, most: u64, full_check: bool) -> Self {
        match (missing, left <= most, full_check) {
            (0, _, false) => Self::Seeds,
            (0, _, true) => Self::Checks,
            (_, true, _) => Self::Fetches { left },
            (_, false, _) => Self::Waits { left },
        }
    }

    /// Whether every file is its source's.
    const fn lacks_nothing(self) -> bool {
        match self {
            Self::Seeds | Self::Checks => true,
            Self::Fetches { .. } | Self::Waits { .. } => false,
        }
    }

    /// What a cross-seed that starts so decides of the item it was asked for
    /// by.
    pub const fn decision(self) -> SnatchDecision {
        match self {
            Self::Seeds | Self::Checks => SnatchDecision::Added,
            Self::Fetches { .. } => SnatchDecision::AddedPartly,
            Self::Waits { .. } => SnatchDecision::AddedWaiting,
        }
    }

    const fn told(self) -> CrossSeedStarted {
        match self {
            Self::Seeds | Self::Checks => CrossSeedStarted::Added,
            Self::Fetches { .. } => CrossSeedStarted::AddedPartly,
            Self::Waits { .. } => CrossSeedStarted::AddedWaiting,
        }
    }

    /// The same of one a dry run did not add.
    pub const fn would_decide(self) -> SnatchDecision {
        match self {
            Self::Seeds | Self::Checks => SnatchDecision::WouldAdd,
            Self::Fetches { .. } => SnatchDecision::WouldAddPartly,
            Self::Waits { .. } => SnatchDecision::WouldAddWaiting,
        }
    }
}

/// What came of a torrent asked for as a cross-seed that was not refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossSeedOutcome {
    Added(CrossSeeded),
    /// A dry run: nothing was placed or added.
    WouldAdd(WouldBeCrossSeed),
    /// The same torrent is here: it gained `count` trackers of the one
    /// asked for. `left_out` more are of the network it is not on.
    TrackersAdded {
        job_id: JobId,
        count: usize,
        left_out: usize,
    },
    /// The same torrent is here and gained none: `left_out` of the trackers
    /// asked for are of the network it is not on.
    TrackersLeftOut {
        job_id: JobId,
        left_out: usize,
    },
}

/// Why a torrent was not added as a cross-seed. Nothing of it is left.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum CrossSeedRefusal {
    #[error("already here as job {}", .0.0)]
    AlreadyHeld(JobId),
    /// As an ordinary add of the torrent would be refused.
    #[error("{0}")]
    Add(AddError),
    /// No torrent here has a file of its largest file's length. `more` as
    /// in `NoMatch`.
    #[error("no torrent here may have its files")]
    NothingAlike { more: bool },
    /// Those that may were matched, and none has all its files: why the
    /// first does not. `more` when some were left unlooked at, past the
    /// most one add looks at.
    #[error("job {} does not have its files: {refusal}", .source_job.0)]
    NoMatch {
        source_job: JobId,
        refusal: matcher::Refusal,
        more: bool,
    },
    /// Files were paired with a torrent's, and no pairing was proven: why
    /// the first was not.
    #[error("job {} is not proven to have its files: {refusal}", .source_job.0)]
    NotProven {
        source_job: JobId,
        refusal: prover::Refusal,
        more: bool,
    },
    #[error("the files of job {} could not be placed for it: {refusal}", .source_job.0)]
    NotPlaced {
        source_job: JobId,
        refusal: cross_place::Refusal,
        more: bool,
    },
    /// A torrent that may have its files is here, and is yet to be brought
    /// back; one `held` was tried, and is not until its torrent is resumed
    /// or tried again.
    #[error("job {} is not brought back yet", .source_job.0)]
    NotRestored { source_job: JobId, held: bool },
    /// No torrent looked at has its files, and not all that may have them
    /// could be looked at.
    #[error("{0}")]
    NotAllSeen(Unseen),
    #[error("{0}")]
    Failed(CrossSeedFailure),
    /// Cross-seeding is off, or not in this build. Whatever the torrent is: it
    /// was not looked at.
    #[error("{0}")]
    NoCrossSeeding(#[from] CrossSeedingRefusal),
}

/// Why torrents that may have a candidate's files were not looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unseen {
    /// The files of those stored before there was an index are being indexed.
    #[error("the files of the torrents here are still being indexed")]
    Indexing,
    /// What is stored of one that may have them does not read, and never
    /// will.
    #[error("a torrent here that may have its files could not be read")]
    Unread,
}

/// What of Weaver's own stood in the way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CrossSeedFailure {
    #[error("the database could not be read or written")]
    Store,
    #[error("the work on it was stopped")]
    Stopped,
    #[error("the folder its files would go in could not be told")]
    Folder,
    #[error("the trackers of the torrent already here could not be changed")]
    Trackers,
}

impl CrossSeedFailure {
    // The failure `error` is, logged where it is met.
    fn store(error: StateError) -> CrossSeedRefusal {
        tracing::warn!(%error, "a cross-seed was not looked at to its end");
        CrossSeedRefusal::Failed(Self::Store)
    }

    fn stopped(error: tokio::task::JoinError) -> CrossSeedRefusal {
        tracing::warn!(%error, "the work on a cross-seed ended early");
        CrossSeedRefusal::Failed(Self::Stopped)
    }
}

impl CrossSeedRefusal {
    /// The job it is of, where it is of one alone.
    const fn source_job(&self) -> Option<JobId> {
        match self {
            Self::NoMatch { source_job, .. }
            | Self::NotProven { source_job, .. }
            | Self::NotPlaced { source_job, .. }
            | Self::NotRestored { source_job, .. } => Some(*source_job),
            Self::AlreadyHeld(_)
            | Self::Add(_)
            | Self::NothingAlike { .. }
            | Self::NotAllSeen(_)
            | Self::Failed(_)
            | Self::NoCrossSeeding(_) => None,
        }
    }

    /// Why nothing is decided by it yet; None for one that would be the
    /// same at any time.
    pub fn wait(&self) -> Option<CrossSeedWait> {
        match self {
            Self::AlreadyHeld(_)
            | Self::NothingAlike { .. }
            | Self::NoMatch { .. }
            | Self::NotAllSeen(Unseen::Unread)
            | Self::NoCrossSeeding(CrossSeedingRefusal::LeftOut) => None,
            // It is looked at once cross-seeding is on again.
            Self::NoCrossSeeding(CrossSeedingRefusal::Off) => Some(CrossSeedWait::Stopped),
            Self::Add(error) => match error {
                AddError::NoNetwork(_) => Some(CrossSeedWait::NoNetwork),
                AddError::Refused(
                    admission::Refusal::Removing(_) | admission::Refusal::FilesLeaving(_),
                ) => Some(CrossSeedWait::Removing),
                AddError::Off => Some(CrossSeedWait::Stopped),
                AddError::State(_) => Some(CrossSeedWait::Store),
                AddError::Invalid(_)
                | AddError::Refused(
                    admission::Refusal::Executable(_) | admission::Refusal::Unnamed,
                )
                | AddError::Duplicate(_)
                | AddError::EndedFor(_)
                | AddError::Forbidden(_) => None,
            },
            Self::NotProven { refusal, .. } => wait_of(*refusal),
            Self::NotPlaced { refusal, .. } => match refusal {
                _ if refusal.is_final() => None,
                PlaceRefusal::OwnerUnread => Some(CrossSeedWait::Store),
                PlaceRefusal::SourceClosed
                | PlaceRefusal::SourceMissing { .. }
                | PlaceRefusal::SourceOutside { .. }
                | PlaceRefusal::SourceChanged { .. } => Some(CrossSeedWait::SourceUnread),
                PlaceRefusal::DestinationExists
                | PlaceRefusal::BeingPlaced
                | PlaceRefusal::Folder(_)
                | PlaceRefusal::NoLink
                | PlaceRefusal::SharedPiece { .. }
                | PlaceRefusal::Path { .. }
                | PlaceRefusal::PathTaken { .. }
                | PlaceRefusal::File { .. } => Some(CrossSeedWait::NotPlaced),
            },
            Self::NotRestored { held: true, .. } => Some(CrossSeedWait::SourceHeld),
            Self::NotRestored { held: false, .. } => Some(CrossSeedWait::SourceNotRestored),
            Self::NotAllSeen(Unseen::Indexing) => Some(CrossSeedWait::Indexing),
            Self::Failed(failure) => Some(match failure {
                CrossSeedFailure::Store | CrossSeedFailure::Trackers => CrossSeedWait::Store,
                CrossSeedFailure::Stopped => CrossSeedWait::Stopped,
                CrossSeedFailure::Folder => CrossSeedWait::NotPlaced,
            }),
        }
    }
}

// Why a torrent that could not be proven to have the files may be later.
const fn wait_of(refusal: ProofRefusal) -> Option<CrossSeedWait> {
    if refusal.is_final() {
        return None;
    }
    Some(match refusal {
        ProofRefusal::SeedModeUnchecked => CrossSeedWait::SourceUnchecked,
        ProofRefusal::Incomplete => CrossSeedWait::SourceIncomplete,
        ProofRefusal::FileMissing { .. }
        | ProofRefusal::Read { .. }
        | ProofRefusal::Mismatch { .. }
        | ProofRefusal::RootsDiffer { .. }
        | ProofRefusal::Unproven => CrossSeedWait::SourceUnread,
    })
}

/// What came of a .torrent asked for as a cross-seed, and what is known for
/// another time it is.
#[derive(Debug)]
pub struct CrossSeedAsked {
    /// The torrent's, once its metainfo is read.
    pub hashes: Option<InfoHashes>,
    pub came: Result<CrossSeedOutcome, CrossSeedRefusal>,
    /// The job a refusal is of, where it is of one.
    pub source: Option<(CrossSeedSourceKind, JobId)>,
    /// The torrents that may have its files once they change.
    pub waits_on: Vec<JobId>,
    /// Whether one not in the index yet may.
    pub waits_on_index: bool,
    pub reached: Reached,
}

// What was learned of the torrents looked at for one candidate.
#[derive(Default)]
struct Looked {
    reached: Reached,
    waits_on: Vec<JobId>,
    waits_on_index: bool,
    // The finished Usenet jobs among them.
    usenet: HashSet<JobId>,
}

impl From<AddError> for CrossSeedRefusal {
    fn from(error: AddError) -> Self {
        match error {
            AddError::Duplicate(held) => Self::AlreadyHeld(held),
            other => Self::Add(other),
        }
    }
}

// The most stored metainfo one read takes for the proofs of a candidate.
const PROOF_READ_BYTES: u64 = 16 << 20;

// The torrents matched whose metainfo is yet to be read, in the order they
// are tried, and what the last read of it brought.
struct ToRead {
    ahead: VecDeque<(JobId, u64)>,
    read: HashMap<JobId, Vec<u8>>,
}

impl ToRead {
    // `source` and those tried after it, as many as one read takes. They
    // stay ahead: a read that fails is of `source` alone, and the next is
    // read for again.
    fn next(&mut self, source: JobId) -> Vec<JobId> {
        while self.ahead.front().is_some_and(|(id, _)| *id != source) {
            self.ahead.pop_front();
        }
        let mut bytes = 0u64;
        let fits = self.ahead.iter().take_while(|(_, size)| {
            let first = bytes == 0;
            bytes = bytes.saturating_add((*size).max(1));
            first || bytes <= PROOF_READ_BYTES
        });
        fits.map(|(id, _)| *id).collect()
    }
}

// What the torrents looked at for a candidate came to, while none has made
// it a cross-seed. Of each kind the first is what is told.
#[derive(Default)]
struct CameToNothing {
    // May be otherwise later.
    waiting: Option<CrossSeedRefusal>,
    // Not until the operator does something for its torrent.
    held: Option<CrossSeedRefusal>,
    unplaced: Option<(JobId, cross_place::Refusal)>,
    unproven: Option<(JobId, prover::Refusal)>,
    unmatched: Option<(JobId, matcher::Refusal)>,
}

impl CameToNothing {
    fn refused(&mut self, source: JobId, refusal: SourceRefusal) {
        match refusal {
            SourceRefusal::Unproven(refusal) => {
                self.unproven.get_or_insert((source, refusal));
            }
            SourceRefusal::Unplaced(refusal) => {
                self.unplaced.get_or_insert((source, refusal));
            }
        }
    }

    // One that may be later says so before any that never will, and of those
    // the one that came furthest speaks.
    fn ended(self, unseen: Option<Unseen>, more: bool) -> CrossSeedRefusal {
        if let Some(mut waiting) = self.waiting.or(self.held) {
            if let CrossSeedRefusal::NotProven { more: told, .. }
            | CrossSeedRefusal::NotPlaced { more: told, .. } = &mut waiting
            {
                *told = more;
            }
            return waiting;
        }
        if unseen == Some(Unseen::Indexing) {
            return CrossSeedRefusal::NotAllSeen(Unseen::Indexing);
        }
        if let Some((source_job, refusal)) = self.unplaced {
            return CrossSeedRefusal::NotPlaced {
                source_job,
                refusal,
                more,
            };
        }
        match (self.unproven, self.unmatched) {
            (Some((source_job, refusal)), _) => CrossSeedRefusal::NotProven {
                source_job,
                refusal,
                more,
            },
            (None, Some((source_job, refusal))) => CrossSeedRefusal::NoMatch {
                source_job,
                refusal,
                more,
            },
            (None, None) => match unseen {
                Some(unseen) => CrossSeedRefusal::NotAllSeen(unseen),
                None => CrossSeedRefusal::NothingAlike { more },
            },
        }
    }
}

// A torrent here proven to have a candidate's files, or a finished Usenet job
// whose files are to be proven by the check the candidate begins with.
struct Proven {
    kind: CrossSeedSourceKind,
    source: JobId,
    category_id: Option<u32>,
    pairing: Pairing,
    files: Arc<Files>,
    proof: CrossSeedProof,
    start: CrossSeedStart,
}

impl Proven {
    const fn would_be(&self) -> WouldBeCrossSeed {
        WouldBeCrossSeed {
            source_kind: self.kind,
            source: self.source,
            proof: self.proof,
            start: self.start,
        }
    }

    fn not_placed(&self, refusal: PlaceRefusal) -> CrossSeedRefusal {
        CrossSeedRefusal::NotPlaced {
            source_job: self.source,
            refusal,
            more: false,
        }
    }
}

// A cross-seed on its way to being a torrent.
struct Adding<'a> {
    job_id: JobId,
    metainfo: &'a Bytes,
    parsed: &'a Parsed,
    proven: &'a Proven,
    asker: &'a CrossSeedAsker,
    category: Option<&'a CategoryConfig>,
}

impl Adding<'_> {
    // What is written with its row, its files under the names `renamed`
    // gives.
    fn begins(&self, renamed: Renamed) -> Begins {
        Begins {
            snatch: self.asker.item.map(|key| SnatchMade {
                key,
                decision: self.proven.start.decision(),
            }),
            renamed,
            ..Begins::default()
        }
    }
}

// Whether the files of `source` are where `there` found them, and nothing is
// about to take them elsewhere.
fn stays(source: &Live, proven: &Proven, there: &InPlace) -> bool {
    source.moving.is_none()
        && source.record.move_to.is_none()
        && !source.removing
        && source.store.as_ref().is_some_and(|store| {
            let files = store.shared_files();
            Arc::ptr_eq(&files, &proven.files) && there.still(&files)
        })
}

// Whether `source` is as it was when `proven` was: complete and checked, on
// the same files, and neither moving nor on its way out.
fn still_whole(source: &Live, proven: &Proven) -> bool {
    source.moving.is_none()
        && standing(source).is_some_and(|standing| {
            standing.state == SearcheeState::Complete && Arc::ptr_eq(&standing.files, &proven.files)
        })
}

// What of a torrent's a proof goes by, as it stands.
struct Standing {
    state: SearcheeState,
    category_id: Option<u32>,
    files: Arc<Files>,
}

// None for a torrent on its way out, and one with no files yet.
fn standing(torrent: &Live) -> Option<Standing> {
    let store = torrent.store.as_ref().filter(|_| !torrent.removing)?;
    let pieces = store.layout().piece_count();
    let had = store.count() == pieces && !store.unvouched() && torrent.files_held().is_none();
    let state = if torrent.record.seed_mode {
        // Its store takes every piece as had, on the word of its add: those
        // its session has checked are the ones known.
        let checked = match &torrent.attached {
            Some(attached) if attached.handle.seed_mode() => attached
                .handle
                .seed_verified()
                .map_or(0, |checked| checked.count_ones()),
            // Out of it: a check of every piece is what ends it.
            Some(_) if had => pieces as usize,
            Some(_) => 0,
            // Those it had checked when it was last saved, until a session
            // takes it.
            None => match &torrent.verified_at_boot {
                Some(kept) => kept
                    .iter()
                    .flatten()
                    .map(|byte| byte.count_ones())
                    .sum::<u32>() as usize,
                None => torrent.seed_verified,
            },
        };
        if torrent.files_held().is_none() && checked >= pieces as usize {
            SearcheeState::Complete
        } else {
            SearcheeState::SeedModeUnchecked
        }
    } else if had {
        SearcheeState::Complete
    } else {
        SearcheeState::Incomplete
    };
    Some(Standing {
        state,
        category_id: torrent.record.category_id,
        files: store.shared_files(),
    })
}

impl TorrentService {
    /// Adds the torrent whose .torrent `metainfo` is, as a cross-seed of the
    /// first torrent here proven to have its files: complete, in seed mode or
    /// checked first, in that torrent's category, its files linked to that
    /// torrent's, or those themselves where no link can be made.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn cross_seed(
        &self,
        metainfo: Vec<u8>,
        mode: Mode,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        self.cross_seed_by(metainfo, mode, Arc::new(OnMount)).await
    }

    /// `cross_seed`, its files linked by `links`. One already here is
    /// refused, and gains nothing.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn cross_seed_by(
        &self,
        metainfo: Vec<u8>,
        mode: Mode,
        links: Arc<dyn Links>,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        let (metainfo, parsed) = self.cross_seed_read(metainfo).await?;
        let came = self
            .cross_seed_parsed(
                metainfo,
                parsed,
                mode,
                CrossSeedAsker::OPERATOR,
                links,
                &mut Looked::default(),
            )
            .await?;
        match came {
            Came::Added(added) => Ok(added),
            Came::Would(would) => panic!("a dry run added nothing: {would:?}"),
        }
    }

    /// Adds the torrent whose .torrent `metainfo` is, as a cross-seed of the
    /// first torrent or finished Usenet job here that has its files, for
    /// `asker`: matched as `matched` says or else as the settings do, with
    /// the torrent's hashes once its metainfo is read. One the operator asks
    /// for that is here already gives the torrent here its trackers, unless
    /// it is private. What `reached` says of a torrent here is not read
    /// again. In a dry run all of it is as it would be up to where something
    /// would be placed or added, and nothing is.
    pub async fn cross_seed_asked(
        &self,
        metainfo: Vec<u8>,
        matched: Option<CrossSeedMatch>,
        asker: CrossSeedAsker,
        reached: Reached,
    ) -> CrossSeedAsked {
        let asked = self
            .cross_seed_answered(metainfo, matched, asker, reached)
            .await;
        match &asked.came {
            Ok(CrossSeedOutcome::Added(added)) => self.raise_cross_seed_added(*added, asker).await,
            Ok(
                CrossSeedOutcome::WouldAdd(_)
                | CrossSeedOutcome::TrackersAdded { .. }
                | CrossSeedOutcome::TrackersLeftOut { .. },
            ) => {}
            // Nothing of the torrent failed, and nothing of it is kept.
            Err(CrossSeedRefusal::NoCrossSeeding(_)) => {}
            Err(refused) => self.raise_cross_seed_failed(&asked, refused, asker).await,
        }
        asked
    }

    // CROSS_SEED_ADDED for the torrent `added` is.
    async fn raise_cross_seed_added(&self, added: CrossSeeded, asker: CrossSeedAsker) {
        let live = self.inner.live.lock().await;
        let Some(torrent) = live.get(&added.job_id) else {
            return;
        };
        let raised = self
            .script_event(torrent, QueueEvent::CrossSeedAdded)
            .map(|event| {
                event.cross_seed_added(CrossSeedAddedFacts {
                    source_job_id: added.source.0,
                    source_kind: added.source_kind,
                    origin: asker.origin,
                    outcome: added.start.told(),
                })
            });
        self.queue_script_event(raised);
    }

    // CROSS_SEED_FAILED for one the operator handed over, who is not asked
    // again for it. What came of an item is told once its row says it, where
    // that is written.
    async fn raise_cross_seed_failed(
        &self,
        asked: &CrossSeedAsked,
        refused: &CrossSeedRefusal,
        asker: CrossSeedAsker,
    ) {
        match asker.origin {
            CrossSeedOrigin::Operator => {}
            CrossSeedOrigin::Feed | CrossSeedOrigin::Search | CrossSeedOrigin::Announce => return,
        }
        let Some(outcome) = super::queue::decision_of(refused).fault() else {
            return;
        };
        let (source_kind, source_job_id) = asked.source.map(|(kind, id)| (kind, id.0)).unzip();
        let failed = CrossSeedFailedFacts {
            info_hash: asked.hashes.map(|hashes| hashes.best().as_string()),
            source_job_id,
            source_kind,
            origin: asker.origin,
            outcome,
        };
        let told = self.db(move |db| cross_seed_failed(db, failed)).await;
        if let Err(error) = told {
            tracing::warn!(%error, "that a cross-seed failed could not be told of");
        }
    }

    async fn cross_seed_answered(
        &self,
        metainfo: Vec<u8>,
        matched: Option<CrossSeedMatch>,
        asker: CrossSeedAsker,
        reached: Reached,
    ) -> CrossSeedAsked {
        let mut looked = Looked {
            reached,
            ..Looked::default()
        };
        let settings = self.settings().torrent;
        let mode = match matched.unwrap_or(settings.cross_seed_match) {
            CrossSeedMatch::Strict => Mode::Strict,
            CrossSeedMatch::Flexible => Mode::Flexible,
            CrossSeedMatch::Partial => Mode::Partial {
                most_missing_percent: settings.cross_seed_partial_max_missing_percent,
            },
        };
        let (metainfo, parsed) = match self.cross_seed_read(metainfo).await {
            Ok(read) => read,
            Err(refusal) => {
                return CrossSeedAsked {
                    hashes: None,
                    came: Err(refusal),
                    source: None,
                    waits_on: looked.waits_on,
                    waits_on_index: looked.waits_on_index,
                    reached: looked.reached,
                };
            }
        };
        let hashes = parsed.hashes;
        // An automatic one adds no tracker to a torrent here, and a dry run
        // none either.
        let offered = match asker.origin {
            CrossSeedOrigin::Operator if !parsed.private && !settings.cross_seed_dry_run => {
                parsed.trackers.clone()
            }
            CrossSeedOrigin::Operator
            | CrossSeedOrigin::Feed
            | CrossSeedOrigin::Search
            | CrossSeedOrigin::Announce => Vec::new(),
        };
        let links = Arc::new(OnMount);
        let came = match self
            .cross_seed_parsed(metainfo, parsed, mode, asker, links, &mut looked)
            .await
        {
            Ok(Came::Added(added)) => Ok(CrossSeedOutcome::Added(added)),
            Ok(Came::Would(would)) => {
                tracing::info!(
                    origin = ?asker.origin,
                    source_kind = ?would.source_kind,
                    source = would.source.0,
                    start = ?would.start,
                    "a cross-seed would be added, were this no dry run"
                );
                Ok(CrossSeedOutcome::WouldAdd(would))
            }
            Err(CrossSeedRefusal::AlreadyHeld(held)) if !offered.is_empty() => {
                self.cross_seed_trackers(held, offered).await
            }
            Err(refusal) => Err(refusal),
        };
        let refused_of = came.as_ref().err().and_then(CrossSeedRefusal::source_job);
        let source = refused_of.map(|source| {
            let kind = if looked.usenet.contains(&source) {
                CrossSeedSourceKind::Usenet
            } else {
                CrossSeedSourceKind::Torrent
            };
            (kind, source)
        });
        CrossSeedAsked {
            hashes: Some(hashes),
            came,
            source,
            waits_on: looked.waits_on,
            waits_on_index: looked.waits_on_index,
            reached: looked.reached,
        }
    }

    // The trackers a .torrent of the torrent `held` names, given to it.
    async fn cross_seed_trackers(
        &self,
        held: JobId,
        trackers: Vec<TrackerEntry>,
    ) -> Result<CrossSeedOutcome, CrossSeedRefusal> {
        match self.merge_trackers(held, trackers).await {
            Ok(Merged {
                added: 0,
                left_out: 0,
            })
            | Err(ActionError::NotFound(_)) => Err(CrossSeedRefusal::AlreadyHeld(held)),
            Ok(Merged { added: 0, left_out }) => Ok(CrossSeedOutcome::TrackersLeftOut {
                job_id: held,
                left_out,
            }),
            Ok(Merged { added, left_out }) => Ok(CrossSeedOutcome::TrackersAdded {
                job_id: held,
                count: added,
                left_out,
            }),
            Err(error) => {
                tracing::warn!(job_id = held.0, %error, "the trackers of a cross-seed were not added");
                Err(CrossSeedRefusal::Failed(CrossSeedFailure::Trackers))
            }
        }
    }

    /// Refuses unless cross-seeding is on, before anything of a torrent is
    /// read.
    pub fn may_cross_seed(&self) -> Result<(), CrossSeedRefusal> {
        Ok(self.settings().torrent.cross_seeding.required()?)
    }

    async fn cross_seed_read(
        &self,
        metainfo: Vec<u8>,
    ) -> Result<(Bytes, Parsed), CrossSeedRefusal> {
        self.may_cross_seed()?;
        if !self.takes_new() {
            return Err(AddError::Off.into());
        }
        let metainfo = Bytes::from(metainfo);
        let parsed = parse_off(&metainfo).await?;
        Ok((metainfo, parsed))
    }

    async fn cross_seed_parsed(
        &self,
        metainfo: Bytes,
        parsed: Parsed,
        mode: Mode,
        asker: CrossSeedAsker,
        links: Arc<dyn Links>,
        looked: &mut Looked,
    ) -> Result<Came, CrossSeedRefusal> {
        let settings = self.settings().torrent;
        let parsed = Arc::new(parsed);
        // Refused where an ordinary add is. The files it would leave out
        // are here already, and seeded with the rest.
        self.admit(&parsed.manifest).await?;
        self.duplicate(parsed.hashes).await?;
        looked.reached.in_mode(mode);
        let bytes = metainfo.clone();
        let candidate = tokio::task::spawn_blocking(move || Torrent::parse(&bytes))
            .await
            .map_err(CrossSeedFailure::stopped)?
            .map_err(|error| AddError::Invalid(AddInvalid::Unread(error.into())))?;
        let candidate = Arc::new(candidate);
        // Asked before the lookup: one indexed between the two is found.
        looked.waits_on_index = !self.files_are_indexed().await?;
        let alike = Arc::clone(&candidate);
        #[cfg(any(test, feature = "test-support"))]
        let between = std::mem::take(&mut *super::locked(&self.inner.holds.seams.lookup_meets));
        #[cfg(not(any(test, feature = "test-support")))]
        let between = BetweenReads::default();
        // Those that are whole first, and by a walk of their own: however
        // many are still fetching, none is in the way of one that is not,
        // and one of them may be waited for.
        let Alike { ended, unfinished } = self
            .db(move |db| stored_alike(db, &alike, mode, between))
            .await
            .map_err(CrossSeedFailure::store)?;
        let more = ended.more || unfinished.more;
        let unseen = if looked.waits_on_index {
            Some(Unseen::Indexing)
        } else {
            (ended.unread > 0 || unfinished.unread > 0).then_some(Unseen::Unread)
        };
        let mut nothing = CameToNothing::default();
        let mut matched = Vec::new();
        for examined in ended.examined.into_iter().chain(unfinished.examined) {
            match examined.decision {
                Decision::MatchedExactly(pairing)
                | Decision::MatchedByLength(pairing)
                | Decision::MatchedPartly(pairing) => match looked.reached.of(examined.id) {
                    Some(refusal) => nothing.refused(examined.id, refusal),
                    None => matched.push((examined.id, pairing)),
                },
                Decision::Refused(refusal) => {
                    nothing.unmatched.get_or_insert((examined.id, refusal));
                }
            }
        }
        let ids: Vec<_> = matched.iter().map(|(source, _)| *source).collect();
        let (sizes, in_place) = if ids.is_empty() {
            Default::default()
        } else {
            self.db(move |db| Ok((db.torrent_sizes_of(&ids)?, db.torrents_in_place(&ids)?)))
                .await
                .map_err(CrossSeedFailure::store)?
        };
        // One on its way out is not among them.
        let mut sizes: HashMap<_, _> = sizes.into_iter().collect();
        matched.retain(|(source, _)| sizes.contains_key(source));
        // Nor is one in place, whose files are another torrent's: what is
        // made of them is made of that one.
        let passed_over = matched
            .iter()
            .map(|(source, _)| *source)
            .find(|source| in_place.contains(source));
        matched.retain(|(source, _)| !in_place.contains(source));
        let mut to_read = ToRead {
            ahead: matched
                .iter()
                .filter_map(|(source, _)| Some((*source, sizes.remove(source)?)))
                .collect(),
            read: HashMap::new(),
        };
        // The first torrent here, in the lookup's order, proven to have the
        // files, and whose files can be placed.
        for (source, pairing) in matched {
            let proven = match self.proven(&candidate, source, pairing, &mut to_read).await {
                Ok(Some(proven)) => proven,
                Ok(None) => continue,
                Err(CrossSeedRefusal::NotProven {
                    source_job,
                    refusal,
                    ..
                }) if refusal.is_final() => {
                    let refusal = SourceRefusal::Unproven(refusal);
                    looked.reached.keep(source_job, refusal);
                    nothing.refused(source_job, refusal);
                    continue;
                }
                Err(waiting) => {
                    looked.waits_on.push(source);
                    let first =
                        if matches!(waiting, CrossSeedRefusal::NotRestored { held: true, .. }) {
                            &mut nothing.held
                        } else {
                            &mut nothing.waiting
                        };
                    first.get_or_insert(waiting);
                    continue;
                }
            };
            if settings.cross_seed_dry_run {
                return Ok(Came::Would(proven.would_be()));
            }
            match self
                .placed_and_added(&metainfo, &parsed, proven, asker, &links)
                .await
            {
                Ok(added) => return Ok(Came::Added(added)),
                Err(CrossSeedRefusal::NotPlaced { refusal, .. }) if refusal.is_final() => {
                    let refusal = SourceRefusal::Unplaced(refusal);
                    looked.reached.keep(source, refusal);
                    nothing.refused(source, refusal);
                }
                // Another torrent's files may still be placed.
                Err(
                    waiting @ (CrossSeedRefusal::NotPlaced { .. }
                    | CrossSeedRefusal::Failed(CrossSeedFailure::Folder)),
                ) => {
                    looked.waits_on.push(source);
                    nothing.waiting.get_or_insert(waiting);
                }
                Err(refusal) => return Err(refusal),
            }
        }
        // Not kept as reached: moved, it has files of its own.
        if let Some(source) = passed_over {
            nothing.refused(source, SourceRefusal::Unproven(prover::Refusal::Unproven));
        }
        if !settings.cross_seeds_usenet_jobs() {
            return Err(nothing.ended(unseen, more));
        }
        // No torrent here is its source: a finished Usenet job may be.
        let alike = Arc::clone(&candidate);
        let found = self
            .db(move |db| find(&UsenetLookup(db), &alike, mode, None))
            .await
            .map_err(CrossSeedFailure::store)?;
        for examined in found.examined {
            let source = examined.id;
            looked.usenet.insert(source);
            let pairing = match examined.decision {
                Decision::MatchedExactly(pairing)
                | Decision::MatchedByLength(pairing)
                | Decision::MatchedPartly(pairing) => pairing,
                Decision::Refused(refusal) => {
                    nothing.unmatched.get_or_insert((source, refusal));
                    continue;
                }
            };
            let added = match self
                .usenet_source(&candidate, &parsed.layout, source, pairing)
                .await
            {
                Ok(Some(proven)) if settings.cross_seed_dry_run => {
                    return Ok(Came::Would(proven.would_be()));
                }
                Ok(Some(proven)) => {
                    self.placed_and_added(&metainfo, &parsed, proven, asker, &links)
                        .await
                }
                // What it delivered is not there as it was: it is no source.
                Ok(None) => continue,
                Err(refusal) => Err(refusal),
            };
            match added {
                Ok(added) => return Ok(Came::Added(added)),
                Err(CrossSeedRefusal::NotPlaced { refusal, .. }) if refusal.is_of_the_source() => {}
                Err(CrossSeedRefusal::NotPlaced { refusal, .. }) if refusal.is_final() => {
                    nothing.refused(source, SourceRefusal::Unplaced(refusal));
                }
                // Another job's files may still be placed.
                Err(
                    waiting @ (CrossSeedRefusal::NotPlaced { .. }
                    | CrossSeedRefusal::Failed(CrossSeedFailure::Folder)),
                ) => {
                    nothing.waiting.get_or_insert(waiting);
                }
                Err(refusal) => return Err(refusal),
            }
        }
        Err(nothing.ended(unseen, more || found.more))
    }

    // `place_and_add`, to its end whatever becomes of the caller, so files
    // are never left placed for no torrent.
    async fn placed_and_added(
        &self,
        metainfo: &Bytes,
        parsed: &Arc<Parsed>,
        proven: Proven,
        asker: CrossSeedAsker,
        links: &Arc<dyn Links>,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        let work = self
            .inner
            .file_work
            .begin()
            .map_err(|_| CrossSeedRefusal::Failed(CrossSeedFailure::Stopped))?;
        let service = self.clone();
        let (metainfo, parsed, links) = (metainfo.clone(), Arc::clone(parsed), Arc::clone(links));
        work.run(async move {
            service
                .place_and_add(metainfo, &parsed, proven, asker, links)
                .await
        })
        .await
        .map_err(CrossSeedFailure::stopped)?
    }

    // The finished Usenet job `source`, matched to `candidate` by `pairing`,
    // once each file it is paired by is there and of its length. None for one
    // whose files are not as it delivered them, and one that left the history.
    // Its bytes were never compared with any torrent's, so every piece is read
    // before anything is said of it, whatever the settings say.
    async fn usenet_source(
        &self,
        candidate: &Torrent,
        layout: &Arc<PieceLayout>,
        source: JobId,
        pairing: Pairing,
    ) -> Result<Option<Proven>, CrossSeedRefusal> {
        let held = self
            .db(move |db| db.usenet_source(source))
            .await
            .map_err(CrossSeedFailure::store)?;
        let Some(held) = held else {
            return Ok(None);
        };
        let listed = held.files.into_iter().map(|file| PieceFile {
            name: file.path,
            length: file.length,
            padding: false,
        });
        // It is in no pieces: one that holds it all stands for them.
        let Ok(files) = PieceLayout::new(u64::MAX, listed.collect())
            .map_err(std::io::Error::other)
            .and_then(|of| Files::new(&of, &Renamed::default(), Location::from_text(&held.dir)))
        else {
            tracing::warn!(
                job_id = source.0,
                "a finished job has a file whose name nothing can be linked by"
            );
            return Ok(None);
        };
        let files = Arc::new(files);
        let (layout, pairs) = (Arc::clone(layout), pairing.pairs().to_vec());
        let there = Arc::clone(&files);
        let looked =
            tokio::task::spawn_blocking(move || cross_place::there(&layout, &pairs, &there))
                .await
                .map_err(CrossSeedFailure::stopped)?;
        match looked {
            Ok(()) => {}
            Err(refusal) if refusal.is_of_the_source() => return Ok(None),
            Err(refusal) => {
                return Err(CrossSeedRefusal::NotPlaced {
                    source_job: source,
                    refusal,
                    more: false,
                });
            }
        }
        let settings = self.settings();
        let category_id = held.category.as_deref().and_then(|name| {
            let mut categories = settings.categories.iter();
            categories
                .find(|category| category.name.eq_ignore_ascii_case(name))
                .map(|category| category.id)
        });
        Ok(Some(Proven {
            kind: CrossSeedSourceKind::Usenet,
            source,
            category_id,
            start: CrossSeedStart::of(
                pairing.missing().len(),
                pairing.left(candidate),
                self.most_left_to_start(),
                true,
            ),
            pairing,
            files,
            proof: CrossSeedProof::ByFullCheck,
        }))
    }

    // Whether the lookup finds every torrent there is to find. Once it does,
    // it does for good.
    async fn files_are_indexed(&self) -> Result<bool, CrossSeedRefusal> {
        use std::sync::atomic::Ordering::Relaxed;
        if self.inner.files_indexed.load(Relaxed) {
            return Ok(true);
        }
        let filled = self
            .db(|db| db.file_index_filled())
            .await
            .map_err(CrossSeedFailure::store)?;
        if filled {
            self.files_indexed();
        }
        Ok(filled)
    }

    /// The pass that indexes the files of the torrents stored before has
    /// ended: one it could not read is not waited for.
    pub fn files_indexed(&self) {
        self.inner
            .files_indexed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    // `source`, matched to `candidate` by `pairing`, proven to have its
    // files. None for one that went since it was matched. A refusal is of
    // this torrent alone: another may still be proven.
    async fn proven(
        &self,
        candidate: &Arc<Torrent>,
        source: JobId,
        pairing: Pairing,
        to_read: &mut ToRead,
    ) -> Result<Option<Proven>, CrossSeedRefusal> {
        let not_proven = |refusal| CrossSeedRefusal::NotProven {
            source_job: source,
            refusal,
            more: false,
        };
        // Early in a start its files may not be looked at yet.
        if self.restore_job(source).await {
            self.attach(source).await;
        }
        let standing = {
            let live = self.inner.live.lock().await;
            match live.get(&source) {
                Some(torrent) if torrent.awaits_restore() => {
                    return Err(CrossSeedRefusal::NotRestored {
                        source_job: source,
                        held: torrent.restore_held.is_some(),
                    });
                }
                Some(torrent) => standing(torrent),
                // It is stored, and has yet to be brought back.
                None => {
                    return Err(CrossSeedRefusal::NotRestored {
                        source_job: source,
                        held: false,
                    });
                }
            }
        };
        let standing = standing.ok_or(not_proven(prover::Refusal::Incomplete))?;
        if !to_read.read.contains_key(&source) {
            let ids = to_read.next(source);
            let together = ids.len() > 1;
            to_read.read = match self.sealed(ids).await {
                // Read alone, so one that cannot be read is of itself alone.
                Err(_) if together => self.sealed(vec![source]).await,
                read => read,
            }
            .map_err(CrossSeedFailure::store)?;
        }
        // Removed since it was matched.
        let Some(sealed) = to_read.read.remove(&source) else {
            return Ok(None);
        };
        let searchee = self
            .db(move |db| Ok(StoredTorrents(db).opened(source, sealed)))
            .await
            .map_err(CrossSeedFailure::store)?;
        let Some(searchee) = searchee else {
            return Ok(None);
        };
        let proof = ToProve {
            candidate: Arc::clone(candidate),
            searchee: Arc::new(searchee),
            pairing,
            state: standing.state,
            files: Arc::clone(&standing.files),
            disk: Arc::clone(&self.inner.env.disk),
        }
        .run()
        .await
        .map_err(CrossSeedFailure::stopped)?;
        let (proof, pairing) = proof.map_err(not_proven)?;
        Ok(Some(Proven {
            kind: CrossSeedSourceKind::Torrent,
            source,
            category_id: standing.category_id,
            start: CrossSeedStart::of(
                pairing.missing().len(),
                pairing.left(candidate),
                self.most_left_to_start(),
                self.settings().torrent.cross_seed_full_check,
            ),
            pairing,
            files: standing.files,
            proof: CrossSeedProof::Before(proof),
        }))
    }

    // The metainfo of each of `ids`, as it is kept.
    async fn sealed(&self, ids: Vec<JobId>) -> Result<HashMap<JobId, Vec<u8>>, StateError> {
        #[cfg(any(test, feature = "test-support"))]
        let seams = self.inner.holds.seams.clone();
        self.db(move |db| {
            #[cfg(any(test, feature = "test-support"))]
            if super::locked(&seams.proof_unread).is_some_and(|id| ids.contains(&id)) {
                return Err(StateError::Database(
                    crate::persistence::StoreFault::injected("unread"),
                ));
            }
            StoredTorrents(db).sealed(&ids)
        })
        .await
    }

    async fn place_and_add(
        &self,
        metainfo: Bytes,
        parsed: &Parsed,
        proven: Proven,
        asker: CrossSeedAsker,
        links: Arc<dyn Links>,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        let settings = self.settings();
        let category = proven.category_id.and_then(|id| {
            settings
                .categories
                .iter()
                .find(|category| category.id == id)
        });
        let job_id = self.reserve().await?;
        let adding = Adding {
            job_id,
            metainfo: &metainfo,
            parsed,
            proven: &proven,
            asker: &asker,
            category,
        };
        let parent = completion_parent(
            &settings.complete_root(),
            &settings.categories,
            category.map(|category| category.name.as_str()),
        )
        .map_err(|error| {
            tracing::warn!(%error, "a cross-seed has no folder to go in");
            CrossSeedRefusal::Failed(CrossSeedFailure::Folder)
        })?;
        let (bytes, layout, at) = (metainfo.clone(), Arc::clone(&parsed.layout), parent.clone());
        let renamed =
            tokio::task::spawn_blocking(move || names_under(&bytes, &layout, name_rules(&at)))
                .await
                .map_err(CrossSeedFailure::stopped)?
                .map_err(|error| {
                    CrossSeedRefusal::Add(AddError::Invalid(AddInvalid::Metainfo(error)))
                })?;
        let to_place = Arc::new(ToPlace {
            job_id,
            parent,
            tracker_dir: tracker_dir(&parsed.trackers),
            name: parsed.manifest.name.clone(),
            layout: Arc::clone(&parsed.layout),
            renamed: renamed.clone(),
            pairs: proven.pairing.pairs().to_vec(),
            missing: proven.pairing.missing().to_vec(),
            source: Arc::clone(&proven.files),
            placing: Arc::clone(&self.inner.placing),
        });
        let placement = loop {
            // Heard from before the attempt, so none that ends meanwhile is
            // missed.
            let ended = self.inner.placing.ended();
            let (to_place, by) = (Arc::clone(&to_place), Arc::clone(&links));
            let placed = self
                .db(move |db| Ok(to_place.run(&*by, &StoredTorrents(db))))
                .await
                .map_err(CrossSeedFailure::store)?;
            match placed {
                Ok(placement) => break placement,
                // It ends by itself, and may be this very torrent's.
                Err(PlaceRefusal::BeingPlaced) => {
                    #[cfg(any(test, feature = "test-support"))]
                    self.inner
                        .holds
                        .seams
                        .placements_waited
                        .send_modify(|waited| *waited += 1);
                    ended.await;
                    self.duplicate(parsed.hashes).await?;
                }
                // A Usenet job's folder is its own to delete: nothing else is
                // seeded from it.
                Err(refusal)
                    if refusal.is_no_link()
                        && proven.start.lacks_nothing()
                        && proven.kind == CrossSeedSourceKind::Torrent =>
                {
                    let torrent = self.add_in_place(&adding, links).await?;
                    return Ok(self.cross_seeded(torrent, &adding, LinkKind::InPlace).await);
                }
                Err(refusal) => return Err(proven.not_placed(refusal)),
            }
        };
        let link = placement.link;
        let record = TorrentRecord {
            storage_dir: Some(placement.dir.to_string()),
            ..self.cross_seed_record(&adding, link)
        };
        let held = held_at(&record, held_tops(current_names(&parsed.layout, &renamed))).await;
        let inserted = {
            // Under the lock its source's removal and move begin under, and
            // its pieces are given up: the row is there before any of them.
            let live = self.inner.live.lock().await;
            let stands = match proven.kind {
                CrossSeedSourceKind::Torrent => live
                    .get(&proven.source)
                    .is_some_and(|source| still_whole(source, &proven)),
                // What was linked was looked at as it was linked, and is
                // the cross-seed's whatever becomes of the job.
                CrossSeedSourceKind::Usenet => true,
            };
            if stands {
                let begins = adding.begins(renamed);
                Some(
                    self.insert(record, &parsed.trackers, Some(held), begins)
                        .await,
                )
            } else {
                None
            }
        };
        let torrent = match inserted {
            Some(Ok(torrent)) => torrent,
            Some(Err(why)) => {
                undo(placement).await;
                return Err(self.not_inserted(why).await.into());
            }
            None => {
                undo(placement).await;
                return Err(proven.not_placed(PlaceRefusal::SourceClosed));
            }
        };
        let placement = stored(placement).await;
        let added = self.cross_seeded(torrent, &adding, link).await;
        // One waiting for the folder finds the torrent here, and shown.
        drop(placement);
        Ok(added)
    }

    // The row of a cross-seed whose files are its source's by `link`, but
    // for where they are.
    fn cross_seed_record(&self, adding: &Adding<'_>, link: LinkKind) -> TorrentRecord {
        let Adding {
            job_id,
            metainfo,
            parsed,
            proven,
            asker,
            category,
        } = *adding;
        let request = AddRequest {
            // The record is handed the metainfo itself.
            source: AddSource::Metainfo(Vec::new()),
            category: None,
            policy_override: None,
            paused: false,
            forced: false,
            // The torrent its files are of unpacks them, if any does.
            unpack: Some(false),
            metadata: Vec::new(),
            upload_limit: None,
            download_limit: None,
            placement: super::Placement::default(),
            tags: Vec::new(),
        };
        let unchecked = proven.start == CrossSeedStart::Seeds;
        // A clone is written like any file; of hard links, those files alone
        // are the source's, which are all of them for one that lacks none.
        let linked_files =
            (!proven.start.lacks_nothing() && link == LinkKind::HardLinked).then(|| {
                let linked = proven.pairing.pairs().iter().map(|pair| pair.candidate);
                LinkedFiles::of(parsed.layout.file_count() as u32, linked)
            });
        let of = |kind| (proven.kind == kind).then_some(proven.source);
        let made = self.record(
            job_id,
            &request,
            category,
            parsed.hashes,
            parsed.manifest.name.clone(),
            TorrentSource::Metainfo,
            Some(metainfo.clone()),
        );
        TorrentRecord {
            seed_mode: unchecked,
            // Any other is checked first, every piece: it says nothing to
            // its trackers, and fetches nothing, until then.
            kept: if unchecked {
                made.kept
            } else {
                KeptIntent::AwaitingCheck
            },
            private: parsed.private,
            cross_seed: Some(CrossSeed {
                source_kind: Some(proven.kind),
                source: of(CrossSeedSourceKind::Torrent),
                usenet_source: of(CrossSeedSourceKind::Usenet),
                link: Some(link),
                origin: Some(asker.origin),
                origin_id: asker.id,
                linked_files,
            }),
            ..made
        }
    }

    // The cross-seed stored as `torrent`, begun.
    async fn cross_seeded(
        &self,
        torrent: Live,
        adding: &Adding<'_>,
        link: LinkKind,
    ) -> CrossSeeded {
        let Adding {
            job_id,
            parsed,
            proven,
            ..
        } = *adding;
        // On the heap, once a cross-seed, as in `add_as`.
        Box::pin(self.begin_added(torrent, parsed, &[], &[], Origin::Added)).await;
        tracing::info!(
            job_id = job_id.0,
            source_kind = ?proven.kind,
            source = proven.source.0,
            proof = ?proven.proof,
            ?link,
            start = ?proven.start,
            "a cross-seed was added"
        );
        CrossSeeded {
            job_id,
            source_kind: proven.kind,
            source: proven.source,
            proof: proven.proof,
            link,
            start: proven.start,
        }
    }

    // The cross-seed added over its source's own files, with nothing placed:
    // each of its files is the source's, under the name that has. Its folder
    // is the source's; where the source's files sit in a folder others share,
    // its files are there and it has no folder of its own, as any torrent
    // added there. Nothing of one refused is left.
    async fn add_in_place(
        &self,
        adding: &Adding<'_>,
        links: Arc<dyn Links>,
    ) -> Result<Live, CrossSeedRefusal> {
        let Adding { parsed, proven, .. } = *adding;
        let (layout, files) = (Arc::clone(&parsed.layout), Arc::clone(&proven.files));
        let (pairs, missing) = (
            proven.pairing.pairs().to_vec(),
            proven.pairing.missing().to_vec(),
        );
        let looked = tokio::task::spawn_blocking(move || {
            cross_place::in_place(&*links, &layout, &pairs, &missing, &files)
        })
        .await
        .map_err(CrossSeedFailure::stopped)?;
        let there = looked.map_err(|refusal| proven.not_placed(refusal))?;
        // It is being moved, renamed or removed.
        let changing = || proven.not_placed(PlaceRefusal::SourceClosed);
        // Whether the source's files are in a folder that is not its own.
        let shared = {
            let live = self.inner.live.lock().await;
            live.get(&proven.source)
                .filter(|source| stays(source, proven, &there))
                .map(|source| source.record.files_dir.is_some())
        };
        let Some(shared) = shared else {
            undo_in_place(there).await;
            return Err(changing());
        };
        let dir = there.dir.to_string();
        let mut record = self.cross_seed_record(adding, LinkKind::InPlace);
        let folder = match shared {
            true => AddedIn::Shared(dir),
            false => AddedIn::Own(dir),
        };
        folder.put_on(&mut record);
        let held = held_at(&record, held_tops(there.names.iter().map(String::as_str))).await;
        let inserted = {
            // No move, rename or removal of the source begins before the row
            // is there for it to find: each is marked under this lock first.
            let live = self.inner.live.lock().await;
            let source = live.get(&proven.source);
            if source.is_some_and(|source| {
                stays(source, proven, &there) && source.record.files_dir.is_some() == shared
            }) {
                let begins = adding.begins(there.renamed.clone());
                let trackers = &parsed.trackers;
                Some(self.insert(record, trackers, Some(held), begins).await)
            } else {
                None
            }
        };
        match inserted {
            Some(Ok(torrent)) => Ok(torrent),
            Some(Err(why)) => {
                undo_in_place(there).await;
                Err(self.not_inserted(why).await.into())
            }
            None => {
                undo_in_place(there).await;
                Err(changing())
            }
        }
    }

    // The most bytes a cross-seed that lacks files starts by itself with.
    fn most_left_to_start(&self) -> u64 {
        u64::from(self.settings().torrent.cross_seed_partial_max_missing_bytes)
    }

    // A cross-seed that is checked first joined a session: once its
    // check there ends, it starts when little enough is left to fetch, and
    // is left paused otherwise, as when the check failed. One that failed
    // for a file it may not write is stopped by that, as any is, and says
    // so where a paused one would not. What the operator asked of it
    // meanwhile stands. A session that stops decides nothing: it is checked
    // in the next one.
    pub(super) fn start_after_check(
        &self,
        job_id: JobId,
        session: &Arc<weaver_torrent::Session>,
        handle: &Arc<weaver_torrent::ManagedTorrent>,
    ) {
        let service = self.clone();
        let stopping = session.cancellation_token().clone().cancelled_owned();
        let handle = Arc::clone(handle);
        self.keep(tokio::spawn(async move {
            let checked = tokio::select! {
                biased;
                () = stopping => return,
                checked = handle.wait_until_initialized() => checked.is_ok(),
            };
            let mut live = service.live_for_edit(&[job_id]).await;
            let Some(torrent) = live.get_mut(&job_id) else {
                return;
            };
            let same = torrent
                .attached
                .as_ref()
                .is_some_and(|attached| Arc::ptr_eq(&attached.handle, &handle));
            if !same || torrent.record.kept != KeptIntent::AwaitingCheck {
                return;
            }
            let left = torrent.store.as_ref().map(|store| store.left());
            let starts = checked && left.is_some_and(|left| left <= service.most_left_to_start());
            let faulted = torrent
                .store
                .as_ref()
                .is_some_and(|store| store.linked_fault().is_some());
            let intent = if starts || faulted {
                TorrentIntent::Resumed
            } else {
                TorrentIntent::Paused
            };
            // Not kept, it is checked and judged again after a restart.
            if let Err(error) = service
                .db(move |db| db.update_torrent_intent(job_id, intent))
                .await
            {
                tracing::warn!(job_id = job_id.0, %error, "could not keep what a cross-seed does after its check");
            }
            let landing = service.intend(torrent, intent, service.inner.clock.unix_ms());
            drop(live);
            tracing::info!(job_id = job_id.0, checked, ?left, ?intent, "a cross-seed was checked");
            let _ = service.landed(landing).await;
            service.inner.raise_ready(job_id);
            if intent == TorrentIntent::Resumed {
                service.apply_queue().await;
            }
            service.publish_job(job_id).await;
        }));
    }
}

/// What was made from what, read from the table.
impl TorrentService {
    async fn read_cross_seeds<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Database) -> Result<T, StateError> + Send + 'static,
    ) -> Result<T, StateError> {
        #[cfg(any(test, feature = "test-support"))]
        self.inner
            .cross_seed_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.db(read).await
    }

    /// What each of `job_ids` was made from, for those whose source is still
    /// here.
    pub async fn cross_seed_sources(
        &self,
        job_ids: &[JobId],
    ) -> Result<HashMap<JobId, (CrossSeedSourceKind, JobId)>, StateError> {
        let job_ids = job_ids.to_vec();
        self.read_cross_seeds(move |db| db.cross_seed_sources(&job_ids))
            .await
    }

    /// The ids of at most `limit` of the torrents made from `source`, by
    /// job id, those after `after`.
    pub async fn cross_seeds_of(
        &self,
        source: JobId,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError> {
        self.read_cross_seeds(move |db| db.cross_seeds_of(source, after, limit))
            .await
    }

    /// The torrents `job_ids` name, in that order, without those gone since:
    /// each with what `shown` asks for and whether it is one file with no
    /// folder.
    pub async fn views_of(&self, job_ids: Vec<JobId>, shown: Shown) -> Vec<(TorrentView, bool)> {
        self.ensure(&job_ids).await;
        self.listed_by(shown, false, true, self.now_ms(), |_, _| job_ids)
            .await
            .into_iter()
            .map(|(view, _, totals)| (view, totals.is_some_and(|totals| totals.one_file)))
            .collect()
    }

    /// How many torrents were made from `source`.
    pub async fn count_cross_seeds_of(&self, source: JobId) -> Result<u64, StateError> {
        self.read_cross_seeds(move |db| db.count_cross_seeds_of(source))
            .await
    }

    /// At most `limit` of the items cross-seeds were asked for, after
    /// `after`, the newest first.
    pub async fn cross_seed_snatches(
        &self,
        after: Option<SnatchPlace>,
        limit: usize,
    ) -> Result<Vec<ListedSnatch>, StateError> {
        self.read_cross_seeds(move |db| db.list_snatches(after, limit))
            .await
    }

    /// How many reads of the cross-seed tables the four above made.
    #[cfg(any(test, feature = "test-support"))]
    pub fn cross_seed_reads(&self) -> usize {
        self.inner
            .cross_seed_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

// `placement` is of a torrent known to be stored. None when the work on that
// ended early: its folder may keep its mark, and is let go of.
async fn stored(placement: Placement) -> Option<Placement> {
    let marked = tokio::task::spawn_blocking(move || {
        placement.stored();
        placement
    });
    marked
        .await
        .inspect_err(|error| tracing::warn!(%error, "the folder of a cross-seed was not finished"))
        .ok()
}

async fn undo(placement: Placement) {
    let dir = placement.dir.clone();
    if let Err(error) = tokio::task::spawn_blocking(move || placement.undo()).await {
        tracing::warn!(dir = %dir, %error, "the files of a cross-seed that was not added stay");
    }
}

// The same of what was made for one in place.
async fn undo_in_place(there: InPlace) {
    let dir = there.dir.clone();
    if let Err(error) = tokio::task::spawn_blocking(move || there.undo()).await {
        tracing::warn!(dir = %dir, %error, "the files made for a cross-seed that was not added stay");
    }
}
