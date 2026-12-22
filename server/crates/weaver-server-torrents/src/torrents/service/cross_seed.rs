// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A cross-seed added: a torrent of files another torrent here has, seeded
// from links to them. Its files are found, paired, proven and linked before
// it is a torrent at all, so nothing of one that comes to nothing reaches a
// tracker or a peer.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use weaver_server_cross_seed::lookup::find;
use weaver_server_cross_seed::matcher::{self, Decision, MOST_LEFT_TO_START, Mode, Pairing};
use weaver_server_cross_seed::prover::{self, SearcheeState};
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_settings::categories::model::completion_parent;
use weaver_server_torrent_store::torrents::cross_place::{
    self, Links, OnMount, Placement, ToPlace, tracker_dir,
};
use weaver_server_torrent_store::torrents::cross_seed::{
    CrossSeedQueries, StoredTorrents, ToProve,
};
use weaver_server_torrent_store::torrents::files::Files;
use weaver_server_torrent_store::torrents::snatches::CrossSeedSnatches;
use weaver_torrent::ResumePeers;
use weaver_torrent::core::hash_id::InfoHashes;

use super::intake::{AddError, AddRequest, AddSource, Parsed, parse_off};
use super::listing::Shown;
use super::live::Live;
use super::retire::{held_at, held_tops};
use super::views::TorrentView;
use super::{ActionError, TorrentService};
use crate::StateError;
use crate::jobs::JobId;
use crate::jobs::class::CrossSeedAsker;
use crate::persistence::Database;
use crate::settings::model::CrossSeedMatch;
use crate::torrents::model::{
    Adopted, CrossSeed, CrossSeedOrigin, KeptIntent, LinkKind, LinkedFiles, TorrentIntent,
    TrackerEntry,
};
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::queries::TorrentsInternalQueries;
use crate::torrents::{TorrentRecord, TorrentSource};

pub use weaver_server_cross_seed::matcher::Refusal as MatchRefusal;
pub use weaver_server_cross_seed::prover::{Proof, ReadCause, Refusal as ProofRefusal};
pub use weaver_server_torrent_store::torrents::cross_place::Refusal as PlaceRefusal;
pub use weaver_server_torrent_store::torrents::snatches::{
    ListedSnatch, SnatchDecision, SnatchPlace, SnatchState,
};

/// A cross-seed added.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CrossSeeded {
    pub job_id: JobId,
    /// The torrent whose files it seeds.
    pub source: JobId,
    pub proof: Proof,
    pub link: LinkKind,
    pub start: CrossSeedStart,
}

/// What a cross-seed added does first. Bytes left are those of the pieces
/// that files its source lacks have a part in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossSeedStart {
    /// It lacks nothing, and seeds.
    Seeds,
    /// It is checked, then fetches what is left by itself.
    Fetches { left: u64 },
    /// It is checked, then waits for the operator to start it: more is left
    /// than one fetches unasked.
    Waits { left: u64 },
}

impl CrossSeedStart {
    /// Of a torrent matched but for `missing` files, with `left` to fetch,
    /// and `most` that one starts by itself with.
    const fn of(missing: usize, left: u64, most: u64) -> Self {
        match (missing, left <= most) {
            (0, _) => Self::Seeds,
            (_, true) => Self::Fetches { left },
            (_, false) => Self::Waits { left },
        }
    }
}

/// What came of a torrent asked for as a cross-seed that was not refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossSeedOutcome {
    Added(CrossSeeded),
    /// The same torrent is here: it gained `count` trackers of the one
    /// asked for.
    TrackersAdded {
        job_id: JobId,
        count: usize,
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
    },
}

impl From<AddError> for CrossSeedRefusal {
    fn from(error: AddError) -> Self {
        match error {
            AddError::Duplicate(held) => Self::AlreadyHeld(held),
            other => Self::Add(other),
        }
    }
}

fn state(error: impl std::fmt::Display) -> CrossSeedRefusal {
    CrossSeedRefusal::Add(AddError::State(error.to_string()))
}

// A torrent here proven to have a candidate's files.
struct Proven {
    source: JobId,
    category_id: Option<u32>,
    pairing: Pairing,
    files: Arc<Files>,
    proof: Proof,
    start: CrossSeedStart,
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
    let had = store.count() == pieces && !store.unvouched() && !torrent.files_missing;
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
        if !torrent.files_missing && checked >= pieces as usize {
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
    /// first torrent here proven to have its files: complete, in seed mode,
    /// in that torrent's category, its files linked to that torrent's.
    pub async fn cross_seed(
        &self,
        metainfo: Vec<u8>,
        mode: Mode,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        self.cross_seed_by(metainfo, mode, Arc::new(OnMount)).await
    }

    /// [`Self::cross_seed`], its files linked by `links`. One already here
    /// is refused, and gains nothing.
    pub async fn cross_seed_by(
        &self,
        metainfo: Vec<u8>,
        mode: Mode,
        links: Arc<dyn Links>,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        let (metainfo, parsed) = self.cross_seed_read(metainfo).await?;
        self.cross_seed_parsed(metainfo, parsed, mode, CrossSeedAsker::OPERATOR, links)
            .await
    }

    /// [`Self::cross_seed`] as `asker` asks for it, matched as `matched`
    /// says or else as the settings do, with the torrent's hashes once its
    /// metainfo is read. One the operator asks for that is here already
    /// gives the torrent here its trackers, unless it is private.
    pub async fn cross_seed_asked(
        &self,
        metainfo: Vec<u8>,
        matched: Option<CrossSeedMatch>,
        asker: CrossSeedAsker,
    ) -> (
        Option<InfoHashes>,
        Result<CrossSeedOutcome, CrossSeedRefusal>,
    ) {
        let mode = match matched.unwrap_or_else(|| self.settings().torrent.cross_seed_match) {
            CrossSeedMatch::Strict => Mode::Strict,
            CrossSeedMatch::Flexible => Mode::Flexible,
            CrossSeedMatch::Partial => Mode::Partial,
        };
        let (metainfo, parsed) = match self.cross_seed_read(metainfo).await {
            Ok(read) => read,
            Err(refusal) => return (None, Err(refusal)),
        };
        let hashes = parsed.hashes;
        // An automatic one adds no tracker to a torrent here.
        let offered = match asker.origin {
            CrossSeedOrigin::Operator if !parsed.private => parsed.trackers.clone(),
            CrossSeedOrigin::Operator
            | CrossSeedOrigin::Feed
            | CrossSeedOrigin::Indexer
            | CrossSeedOrigin::Announce => Vec::new(),
        };
        let links = Arc::new(OnMount);
        let asked = match self
            .cross_seed_parsed(metainfo, parsed, mode, asker, links)
            .await
        {
            Ok(added) => Ok(CrossSeedOutcome::Added(added)),
            Err(CrossSeedRefusal::AlreadyHeld(held)) if !offered.is_empty() => {
                self.cross_seed_trackers(held, offered).await
            }
            Err(refusal) => Err(refusal),
        };
        (Some(hashes), asked)
    }

    // The trackers a .torrent of the torrent `held` names, given to it.
    async fn cross_seed_trackers(
        &self,
        held: JobId,
        trackers: Vec<TrackerEntry>,
    ) -> Result<CrossSeedOutcome, CrossSeedRefusal> {
        match self.merge_trackers(held, trackers).await {
            Ok(0) | Err(ActionError::NotFound(_)) => Err(CrossSeedRefusal::AlreadyHeld(held)),
            Ok(count) => Ok(CrossSeedOutcome::TrackersAdded {
                job_id: held,
                count,
            }),
            Err(error) => Err(state(error)),
        }
    }

    async fn cross_seed_read(
        &self,
        metainfo: Vec<u8>,
    ) -> Result<(Bytes, Parsed), CrossSeedRefusal> {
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
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        // Refused where an ordinary add is. The files it would leave out
        // are here already, and seeded with the rest.
        self.admit(&parsed.manifest).await?;
        self.duplicate(parsed.hashes).await?;
        let proven = self.proven(&metainfo, mode).await?;
        // To its end whatever becomes of the caller, so files are never
        // left placed for no torrent.
        let service = self.clone();
        tokio::spawn(async move {
            service
                .place_and_add(metainfo, parsed, proven, asker, links)
                .await
        })
        .await
        .map_err(state)?
    }

    // The first torrent here, in the lookup's order, proven to have the
    // files of `metainfo`.
    async fn proven(&self, metainfo: &Bytes, mode: Mode) -> Result<Proven, CrossSeedRefusal> {
        let bytes = metainfo.clone();
        let candidate = tokio::task::spawn_blocking(move || Torrent::parse(&bytes))
            .await
            .map_err(state)?
            .map_err(|error| AddError::Invalid(error.to_string()))?;
        let candidate = Arc::new(candidate);
        let looked = Arc::clone(&candidate);
        let found = self
            .db(move |db| find(&StoredTorrents(db), &looked, mode, None))
            .await
            .map_err(state)?;
        let more = found.more;
        let (mut unmatched, mut unproven) = (None, None);
        for examined in found.examined {
            let source_job = examined.id;
            let pairing = match examined.decision {
                Decision::MatchedExactly(pairing)
                | Decision::MatchedByLength(pairing)
                | Decision::MatchedPartly(pairing) => pairing,
                Decision::Refused(refusal) => {
                    unmatched.get_or_insert((source_job, refusal));
                    continue;
                }
            };
            // Early in a start its files may not be looked at yet.
            if self.restore_job(source_job).await {
                self.attach(source_job).await;
            }
            let (standing, waits) = {
                let live = self.inner.live.lock().await;
                match live.get(&source_job) {
                    Some(source) => (standing(source), Some(source.awaits_restore())),
                    None => (None, None),
                }
            };
            let waits = match waits {
                Some(waits) => waits,
                // One on its way out is not named, and is of no use. One that
                // is has yet to be brought back.
                None => {
                    let named = self
                        .db(move |db| db.torrent_sizes_of(&[source_job]))
                        .await
                        .map_err(state)?;
                    if named.is_empty() {
                        continue;
                    }
                    true
                }
            };
            if waits {
                // Nothing can be said of it: that decides nothing.
                return Err(state(format!(
                    "the files of torrent {source_job} could not be looked at yet"
                )));
            }
            let Some(standing) = standing else {
                unproven.get_or_insert((source_job, prover::Refusal::Incomplete));
                continue;
            };
            let searchee = self
                .db(move |db| {
                    use weaver_server_cross_seed::lookup::Searchees;
                    StoredTorrents(db).torrent(source_job)
                })
                .await
                .map_err(state)?;
            // Removed since it was matched.
            let Some(searchee) = searchee else { continue };
            let proof = ToProve {
                candidate: Arc::clone(&candidate),
                searchee: Arc::new(searchee),
                pairing,
                state: standing.state,
                files: Arc::clone(&standing.files),
                disk: Arc::clone(&self.inner.env.disk),
            }
            .run()
            .await
            .map_err(state)?;
            match proof {
                Ok((proof, pairing)) => {
                    let left = pairing.left(&candidate);
                    return Ok(Proven {
                        source: source_job,
                        category_id: standing.category_id,
                        start: CrossSeedStart::of(
                            pairing.missing().len(),
                            left,
                            self.most_left_to_start(),
                        ),
                        pairing,
                        files: standing.files,
                        proof,
                    });
                }
                Err(refusal) => {
                    unproven.get_or_insert((source_job, refusal));
                }
            }
        }
        Err(match (unproven, unmatched) {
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
            (None, None) => CrossSeedRefusal::NothingAlike { more },
        })
    }

    async fn place_and_add(
        &self,
        metainfo: Bytes,
        parsed: Parsed,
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
        let parent = completion_parent(
            &settings.complete_dir,
            &settings.categories,
            category.map(|category| category.name.as_str()),
        )
        .map_err(state)?;
        let job_id = self.reserve().await?;
        let to_place = ToPlace {
            job_id,
            parent,
            tracker_dir: tracker_dir(&parsed.trackers),
            name: parsed.manifest.name.clone(),
            layout: Arc::clone(&parsed.layout),
            pairs: proven.pairing.pairs().to_vec(),
            missing: proven.pairing.missing().to_vec(),
            source: Arc::clone(&proven.files),
            placing: Arc::clone(&self.inner.placing),
        };
        let placement = self
            .db(move |db| Ok(to_place.run(&*links, &StoredTorrents(db))))
            .await
            .map_err(state)?
            .map_err(|refusal| CrossSeedRefusal::NotPlaced {
                source_job: proven.source,
                refusal,
            })?;
        let link = placement.link;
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
        let whole = proven.start == CrossSeedStart::Seeds;
        // A clone is written like any file; of hard links, those files alone
        // are the source's.
        let linked_files = (!whole && link == LinkKind::HardLinked).then(|| {
            let linked = proven.pairing.pairs().iter().map(|pair| pair.candidate);
            LinkedFiles::of(parsed.layout.file_count() as u32, linked)
        });
        let made = self.record(
            job_id,
            &request,
            category,
            parsed.hashes,
            parsed.manifest.name.clone(),
            TorrentSource::Metainfo,
            Some(metainfo),
        );
        let record = TorrentRecord {
            storage_dir: Some(placement.dir.to_string_lossy().into_owned()),
            seed_mode: whole,
            // One that lacks files is checked first, every piece: it says
            // nothing to its trackers, and fetches nothing, until then.
            kept: if whole {
                made.kept
            } else {
                KeptIntent::AwaitingCheck
            },
            private: parsed.private,
            cross_seed: Some(CrossSeed {
                source: Some(proven.source),
                link: Some(link),
                origin: Some(asker.origin),
                origin_id: asker.id,
                linked_files,
            }),
            ..made
        };
        let held = held_at(
            &record,
            held_tops(parsed.manifest.paths.iter().map(String::as_str)),
        )
        .await;
        let inserted = self
            .insert(
                record,
                &parsed.trackers,
                &Adopted::default(),
                Some(held),
                ResumePeers::default(),
                Vec::new(),
            )
            .await;
        let torrent = match inserted {
            Ok(torrent) => torrent,
            Err(error) => {
                undo(placement).await;
                return Err(error.into());
            }
        };
        self.begin_added(torrent, &parsed, &[], &request.tags).await;
        tracing::info!(
            job_id = job_id.0,
            source = proven.source.0,
            proof = ?proven.proof,
            ?link,
            start = ?proven.start,
            "a cross-seed was added"
        );
        Ok(CrossSeeded {
            job_id,
            source: proven.source,
            proof: proven.proof,
            link,
            start: proven.start,
        })
    }

    // The most bytes a cross-seed that lacks files starts by itself with.
    fn most_left_to_start(&self) -> u64 {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(most) = *super::locked(&self.inner.holds.seams.most_left_to_start) {
            return most;
        }
        MOST_LEFT_TO_START
    }

    // A cross-seed made of part of its files joined a session: once its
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

    /// The torrent each of `job_ids` was made from, for those whose source
    /// is still here.
    pub async fn cross_seed_sources(
        &self,
        job_ids: &[JobId],
    ) -> Result<HashMap<JobId, JobId>, StateError> {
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

async fn undo(placement: Placement) {
    let dir: PathBuf = placement.dir.clone();
    if let Err(error) = tokio::task::spawn_blocking(move || placement.undo()).await {
        tracing::warn!(dir = %dir.display(), %error, "the files of a cross-seed that was not added stay");
    }
}
