// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What rules decide, done through the calls a click in the web app makes:
// the actions of one kind as one call, each answered in the order given.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;

use weaver_rules::job::RateLimit;
use weaver_server_composition::{Database, StateError};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::error::SchedulerError;
use weaver_server_orchestration::rss::{RssService, SearchNow};
use weaver_server_pipeline::SchedulerHandle;
use weaver_server_posting::PostingError;
use weaver_server_posting_store::{UploadKind, check_tags};
use weaver_server_rules::{Action, JobActions, Planned};
use weaver_server_rules_store::{ActionResult, JobId as RuleJobId, RuleId};
use weaver_server_settings::tags::{TagsQueries, clean_tag};
use weaver_server_torrent_create::TorrentCreateError;
use weaver_server_torrents::torrents::model::CrossSeedSourceKind;
use weaver_server_torrents::torrents::service::batch::Outcome;
use weaver_server_torrents::torrents::service::{ActionError, TorrentService, TorrentSetting};

use crate::{Uploads, queue_id};

/// Has the cross-seed search sources search for jobs, for the rules that
/// decided it.
pub trait RuleSearches: Send + Sync + 'static {
    /// One answer for all of `jobs`: each is searched for or passed over when
    /// a source's turn comes.
    fn search(
        &self,
        jobs: Vec<(CrossSeedSourceKind, JobId)>,
    ) -> impl Future<Output = ActionResult> + Send;
}

impl RuleSearches for RssService {
    async fn search(&self, jobs: Vec<(CrossSeedSourceKind, JobId)>) -> ActionResult {
        match self.search_cross_seeds_for(&jobs).await {
            Ok(SearchNow::Started) => ActionResult::Applied,
            Ok(
                SearchNow::NotInBuild
                | SearchNow::CrossSeedingOff
                | SearchNow::Off
                | SearchNow::TorrentsOff
                | SearchNow::NoSource
                | SearchNow::NotSearchedFor
                | SearchNow::NotDue,
            ) => ActionResult::NotApplicable,
            Err(error) => {
                tracing::warn!(%error, "a rule's cross-seed search could not be asked for");
                ActionResult::Failed
            }
        }
    }
}

/// A script of the operator's to run for a job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptRun {
    pub job: RuleJobId,
    /// The rule that decided it.
    pub rule: RuleId,
    pub instance_id: Arc<str>,
}

/// Runs scripts of the operator's for jobs, for the rules that decided it.
pub trait RuleScripts: Send + Sync + 'static {
    /// Takes on all of `runs` in one call, and answers for each in the order
    /// given.
    fn run(&self, runs: Vec<ScriptRun>) -> impl Future<Output = Vec<ActionResult>> + Send;
}

pub struct Actions<S, X> {
    scheduler: SchedulerHandle,
    // None while torrents are off.
    torrents: Option<TorrentService>,
    // None where the server keeps no upload jobs.
    uploads: Option<Uploads>,
    db: Database,
    scripts: S,
    // None where nothing searches for cross-seeds.
    searches: Option<X>,
}

// The upload jobs among those of one call.
type UploadKinds = BTreeMap<JobId, UploadKind>;

// An action's place in the order given, and its job.
type At = (usize, JobId);

// The actions of one call by kind.
#[derive(Default)]
struct Kinds {
    add_tags: BTreeMap<Arc<str>, Vec<At>>,
    remove_tags: BTreeMap<Arc<str>, Vec<At>>,
    upload_limits: Vec<(At, RateLimit)>,
    download_limits: Vec<(At, RateLimit)>,
    pauses: Vec<At>,
    resumes: Vec<At>,
    stops: Vec<At>,
    scripts: Vec<(usize, ScriptRun)>,
    searches: Vec<At>,
}

impl Kinds {
    fn of(planned: impl IntoIterator<Item = (usize, Planned)>) -> Self {
        let mut kinds = Self::default();
        for (place, Planned { rule, job, action }) in planned {
            let at = (place, queue_id(job));
            match action {
                Action::AddTag(tag) => kinds.add_tags.entry(tag).or_default().push(at),
                Action::RemoveTag(tag) => kinds.remove_tags.entry(tag).or_default().push(at),
                Action::SetUploadLimit(limit) => kinds.upload_limits.push((at, limit)),
                Action::SetDownloadLimit(limit) => kinds.download_limits.push((at, limit)),
                Action::Pause => kinds.pauses.push(at),
                Action::Resume => kinds.resumes.push(at),
                Action::StopSeeding => kinds.stops.push(at),
                Action::RunScript(instance_id) => kinds.scripts.push((
                    place,
                    ScriptRun {
                        job,
                        rule,
                        instance_id,
                    },
                )),
                Action::SearchCrossSeeds => kinds.searches.push(at),
            }
        }
        kinds
    }
}

#[derive(Clone, Copy)]
enum TagChange {
    Add,
    Remove,
}

#[derive(Clone, Copy)]
enum Direction {
    Upload,
    Download,
}

impl Direction {
    fn setting(self, limit: RateLimit) -> TorrentSetting {
        let limit = Some(match limit {
            RateLimit::None => None,
            RateLimit::BytesPerSecond(rate) => Some(rate.get()),
        });
        match self {
            Self::Upload => TorrentSetting::RateLimits {
                upload: limit,
                download: None,
            },
            Self::Download => TorrentSetting::RateLimits {
                upload: None,
                download: limit,
            },
        }
    }
}

// What came of each action, by its place.
struct Answers(Vec<ActionResult>);

impl Answers {
    fn put(&mut self, place: usize, result: ActionResult) {
        self.0[place] = result;
    }
}

// The tags the upload jobs of one call carry as tags are added to them, held
// to what an upload job may carry.
#[derive(Default)]
struct UploadTags {
    carried: BTreeMap<JobId, Vec<String>>,
    // What the jobs' answer is when their tags could not be read.
    unread: Option<ActionResult>,
}

impl UploadTags {
    fn read(db: &Database, uploads: &[JobId]) -> Self {
        if uploads.is_empty() {
            return Self::default();
        }
        let (mut tags, unread) = match db.tags_of_jobs(uploads) {
            Ok(tags) => (tags, None),
            Err(error) => (Default::default(), Some(of_state(&error))),
        };
        let carried = uploads
            .iter()
            .map(|id| (*id, tags.remove(&id.0).unwrap_or_default()))
            .collect();
        Self { carried, unread }
    }

    // The jobs of `jobs` that may carry `tag` too, and the answers of those
    // that may not.
    fn admit(&mut self, tag: &str, jobs: Vec<At>) -> (Vec<At>, Vec<(usize, ActionResult)>) {
        let mut refused = Vec::new();
        let admitted = jobs
            .into_iter()
            .filter(|(place, id)| {
                let Some(carried) = self.carried.get_mut(id) else {
                    return true;
                };
                if let Some(answer) = self.unread {
                    refused.push((*place, answer));
                    return false;
                }
                if carried.iter().any(|held| held == tag) {
                    return true;
                }
                carried.push(tag.to_owned());
                if check_tags(carried).is_ok() {
                    return true;
                }
                carried.pop();
                refused.push((*place, ActionResult::NotApplicable));
                false
            })
            .collect();
        (admitted, refused)
    }
}

impl<S: RuleScripts, X: RuleSearches> Actions<S, X> {
    pub fn new(
        scheduler: SchedulerHandle,
        torrents: Option<TorrentService>,
        uploads: Option<Uploads>,
        db: Database,
        scripts: S,
        searches: Option<X>,
    ) -> Self {
        Self {
            scheduler,
            torrents,
            uploads,
            db,
            scripts,
            searches,
        }
    }

    // The jobs of `ids` in the queue that are not torrents.
    fn queued(&self, ids: impl Iterator<Item = JobId>) -> BTreeSet<JobId> {
        self.scheduler
            .state()
            .read_queue(|queue| ids.filter(|id| queue.row(*id).is_some()).collect())
    }

    // The jobs of `ids` that are torrents.
    fn torrents_in(&self, ids: &BTreeSet<JobId>) -> BTreeSet<JobId> {
        let Some(torrents) = &self.torrents else {
            return BTreeSet::new();
        };
        let rows = torrents.snapshot().rows_of(ids);
        rows.iter().map(|row| row.view.job_id).collect()
    }

    // The upload jobs among those of `ids` that are in no queue, in one read;
    // `Err` with all of those when it fails.
    async fn uploads_in(&self, ids: BTreeSet<JobId>) -> Result<UploadKinds, BTreeSet<JobId>> {
        let Some(uploads) = &self.uploads else {
            return Ok(UploadKinds::new());
        };
        let mut rest = ids;
        for id in self.queued(rest.iter().copied()) {
            rest.remove(&id);
        }
        for id in self.torrents_in(&rest) {
            rest.remove(&id);
        }
        if rest.is_empty() {
            return Ok(UploadKinds::new());
        }
        let posting = uploads.posting.clone();
        let asked: Vec<u64> = rest.iter().map(|id| id.0).collect();
        let read = tokio::task::spawn_blocking(move || posting.store().kinds_of(&asked)).await;
        let read = read.unwrap_or_else(|error| Err(StateError::TaskEnded(error)));
        match read {
            Ok(kinds) => Ok(kinds
                .into_iter()
                .map(|(id, kind)| (JobId(id), kind))
                .collect()),
            Err(error) => {
                tracing::warn!(%error, "the upload jobs rules decided on could not be read");
                Err(rest)
            }
        }
    }

    // Each kind of upload is paused by the service that runs it: one call for
    // all of `jobs`, each answered at its place.
    async fn pause_uploads(
        &self,
        kind: UploadKind,
        jobs: Vec<At>,
        paused: bool,
        answers: &mut Answers,
    ) {
        if jobs.is_empty() {
            return;
        }
        let ids: Vec<u64> = jobs.iter().map(|(_, id)| id.0).collect();
        let results = match (&self.uploads, kind) {
            (None, _) => vec![ActionResult::JobGone; jobs.len()],
            (Some(uploads), UploadKind::Usenet) => {
                match uploads.posting.set_paused(ids, paused).await {
                    Ok(done) => done
                        .iter()
                        .map(|done| match done {
                            Ok(()) => ActionResult::Applied,
                            Err(error) => of_posting(error),
                        })
                        .collect(),
                    Err(error) => vec![of_posting(&error); jobs.len()],
                }
            }
            (Some(uploads), UploadKind::Torrent) => match &uploads.creator {
                None => vec![ActionResult::NotApplicable; jobs.len()],
                Some(creator) => match creator.set_paused(ids, paused).await {
                    Ok(done) => done
                        .iter()
                        .map(|done| match done {
                            Ok(()) => ActionResult::Applied,
                            Err(error) => of_creation(error),
                        })
                        .collect(),
                    Err(error) => vec![of_creation(&error); jobs.len()],
                },
            },
        };
        for ((place, _), result) in jobs.into_iter().zip(results) {
            answers.put(place, result);
        }
    }

    async fn pause(
        &self,
        jobs: Vec<At>,
        paused: bool,
        uploads: &UploadKinds,
        answers: &mut Answers,
    ) {
        let (mut posts, mut made, mut queued) = (Vec::new(), Vec::new(), Vec::new());
        for at in jobs {
            match uploads.get(&at.1) {
                Some(UploadKind::Usenet) => posts.push(at),
                Some(UploadKind::Torrent) => made.push(at),
                None => queued.push(at),
            }
        }
        self.pause_uploads(UploadKind::Usenet, posts, paused, answers)
            .await;
        self.pause_uploads(UploadKind::Torrent, made, paused, answers)
            .await;
        let jobs = queued;
        if jobs.is_empty() {
            return;
        }
        let ids: BTreeSet<JobId> = jobs.iter().map(|(_, id)| *id).collect();
        let outcome = self.scheduler.set_jobs_paused(ids, paused).await;
        for (place, id) in jobs {
            answers.put(
                place,
                match outcome.get(&id) {
                    Some(Ok(())) => ActionResult::Applied,
                    Some(Err(error)) => of_scheduler(error),
                    None => ActionResult::Failed,
                },
            );
        }
    }

    async fn tag(
        &self,
        change: TagChange,
        tags: BTreeMap<Arc<str>, Vec<At>>,
        uploads: &UploadKinds,
        answers: &mut Answers,
    ) {
        if tags.is_empty() {
            return;
        }
        // The tags' own call passes over an id of no job without a word.
        let named: BTreeSet<JobId> = tags.values().flatten().map(|(_, id)| *id).collect();
        let mut here = self.queued(named.iter().copied());
        here.extend(self.torrents_in(&named));
        let uploads: Vec<JobId> = named
            .into_iter()
            .filter(|id| uploads.contains_key(id))
            .collect();
        here.extend(&uploads);
        let mut writes: Vec<(String, Vec<At>)> = Vec::new();
        for (tag, jobs) in tags {
            let (present, gone): (Vec<At>, Vec<At>) =
                jobs.into_iter().partition(|(_, id)| here.contains(id));
            for (place, _) in gone {
                answers.put(place, ActionResult::JobGone);
            }
            // Taking no tag off a job takes every tag off it, so what is not
            // a tag goes no further.
            match clean_tag(&tag) {
                Some(tag) if !present.is_empty() => writes.push((tag, present)),
                Some(_) => {}
                None => {
                    for (place, _) in present {
                        answers.put(place, ActionResult::NotApplicable);
                    }
                }
            }
        }
        if writes.is_empty() {
            return;
        }
        let db = self.db.clone();
        let written = tokio::task::spawn_blocking(move || {
            let mut results = Vec::new();
            let mut bounds = match change {
                TagChange::Add => UploadTags::read(&db, &uploads),
                TagChange::Remove => UploadTags::default(),
            };
            let mut places = Vec::new();
            let mut groups = Vec::with_capacity(writes.len());
            for (tag, jobs) in writes {
                let (jobs, refused) = bounds.admit(&tag, jobs);
                results.extend(refused);
                let (at, ids): (Vec<usize>, Vec<JobId>) = jobs.into_iter().unzip();
                places.extend(at);
                groups.push((tag, ids));
            }
            // All of them in one write, which fails or stands as one.
            let written = match change {
                TagChange::Add => db.add_job_tag_groups(&groups),
                TagChange::Remove => db.remove_job_tag_groups(&groups),
            };
            let result = match &written {
                Ok(()) => ActionResult::Applied,
                Err(error) => of_state(error),
            };
            results.extend(places.into_iter().map(|place| (place, result)));
            results
        })
        .await;
        // Actions with no answer stand as failed.
        for (place, result) in written.unwrap_or_default() {
            answers.put(place, result);
        }
    }

    // The torrents among `jobs`, once those that are none are answered for.
    fn torrents_of(
        &self,
        jobs: impl Iterator<Item = At>,
        uploads: &UploadKinds,
        answers: &mut Answers,
    ) -> (Option<&TorrentService>, Vec<At>) {
        let jobs: Vec<At> = jobs.collect();
        let queued = self.queued(jobs.iter().map(|(_, id)| *id));
        let mut torrents = Vec::new();
        for (place, id) in jobs {
            if queued.contains(&id) || uploads.contains_key(&id) {
                answers.put(place, ActionResult::NotApplicable);
            } else if self.torrents.is_none() {
                answers.put(place, ActionResult::JobGone);
            } else {
                torrents.push((place, id));
            }
        }
        (self.torrents.as_ref(), torrents)
    }

    async fn limit(
        &self,
        direction: Direction,
        limits: Vec<(At, RateLimit)>,
        uploads: &UploadKinds,
        answers: &mut Answers,
    ) {
        let (Some(service), named) =
            self.torrents_of(limits.iter().map(|(at, _)| *at), uploads, answers)
        else {
            return;
        };
        let by_place: BTreeMap<usize, RateLimit> = limits
            .iter()
            .map(|((place, _), limit)| (*place, *limit))
            .collect();
        let mut left: Vec<(At, TorrentSetting)> = named
            .into_iter()
            .filter_map(|at| Some((at, direction.setting(*by_place.get(&at.0)?))))
            .collect();
        // A change refused ends the batch, so those after it are sent again,
        // each time without the ones answered.
        while !left.is_empty() {
            let changes = left.iter().map(|((_, id), change)| (*id, *change));
            let outcome = service.set_many(changes.collect()).await;
            let sent = left.len();
            left.retain(|((place, id), _)| match outcome.get(id) {
                Some(result) => {
                    answers.put(*place, of_torrent(result));
                    false
                }
                None => true,
            });
            if left.len() == sent {
                return;
            }
        }
    }

    async fn stop_seeding(&self, jobs: Vec<At>, uploads: &UploadKinds, answers: &mut Answers) {
        let (Some(service), named) = self.torrents_of(jobs.into_iter(), uploads, answers) else {
            return;
        };
        if named.is_empty() {
            return;
        }
        let ids: Vec<JobId> = named.iter().map(|(_, id)| *id).collect();
        let outcome: Outcome = service.stop_seeding(&ids).await;
        for (place, id) in named {
            if let Some(result) = outcome.get(&id) {
                answers.put(place, of_torrent(result));
            }
        }
    }

    // A torrent is searched for as one, a job of the queue as a finished
    // Usenet job: a source passes over one that is none yet.
    async fn search(&self, jobs: Vec<At>, uploads: &UploadKinds, answers: &mut Answers) {
        if jobs.is_empty() {
            return;
        }
        let queued = self.queued(jobs.iter().map(|(_, id)| *id));
        let others = jobs.iter().map(|(_, id)| *id);
        let torrents = self.torrents_in(&others.filter(|id| !queued.contains(id)).collect());
        let mut asked = Vec::new();
        let mut subjects = Vec::new();
        for (place, id) in jobs {
            let kind = if uploads.contains_key(&id) {
                answers.put(place, ActionResult::NotApplicable);
                continue;
            } else if queued.contains(&id) {
                CrossSeedSourceKind::Usenet
            } else if torrents.contains(&id) {
                CrossSeedSourceKind::Torrent
            } else {
                answers.put(place, ActionResult::JobGone);
                continue;
            };
            asked.push(place);
            subjects.push((kind, id));
        }
        if subjects.is_empty() {
            return;
        }
        let result = match &self.searches {
            Some(searches) => searches.search(subjects).await,
            None => ActionResult::NotApplicable,
        };
        for place in asked {
            answers.put(place, result);
        }
    }
}

impl<S: RuleScripts, X: RuleSearches> JobActions for Actions<S, X> {
    async fn apply(&self, planned: Vec<Planned>) -> Vec<ActionResult> {
        // One nothing answers for has failed.
        let mut answers = Answers(vec![ActionResult::Failed; planned.len()]);
        let named = planned.iter().map(|planned| queue_id(planned.job));
        // What could not be told from an upload is left as failed.
        let (uploads, unread) = match self.uploads_in(named.collect()).await {
            Ok(uploads) => (uploads, BTreeSet::new()),
            Err(unread) => (UploadKinds::new(), unread),
        };
        let planned = planned.into_iter().enumerate();
        let kinds =
            Kinds::of(planned.filter(|(_, planned)| !unread.contains(&queue_id(planned.job))));
        // Off before on, so an upload that carries all it may can change one
        // tag for another. No job has one tag in both.
        self.tag(TagChange::Remove, kinds.remove_tags, &uploads, &mut answers)
            .await;
        self.tag(TagChange::Add, kinds.add_tags, &uploads, &mut answers)
            .await;
        self.limit(
            Direction::Upload,
            kinds.upload_limits,
            &uploads,
            &mut answers,
        )
        .await;
        self.limit(
            Direction::Download,
            kinds.download_limits,
            &uploads,
            &mut answers,
        )
        .await;
        self.pause(kinds.pauses, true, &uploads, &mut answers).await;
        self.pause(kinds.resumes, false, &uploads, &mut answers)
            .await;
        self.stop_seeding(kinds.stops, &uploads, &mut answers).await;
        self.search(kinds.searches, &uploads, &mut answers).await;
        // Last, so a script finds the job as its rules left it.
        if !kinds.scripts.is_empty() {
            let (places, runs): (Vec<usize>, Vec<ScriptRun>) = kinds.scripts.into_iter().unzip();
            for (place, result) in places.into_iter().zip(self.scripts.run(runs).await) {
                answers.put(place, result);
            }
        }
        answers.0
    }
}

pub(crate) fn of_scheduler(error: &SchedulerError) -> ActionResult {
    match error {
        SchedulerError::JobNotFound(_) => ActionResult::JobGone,
        // The job is not in a state for it.
        SchedulerError::Conflict(_) | SchedulerError::InvalidInput(_) => {
            ActionResult::NotApplicable
        }
        SchedulerError::JobExists(_)
        | SchedulerError::SemanticSuperseded
        | SchedulerError::FilesUnsettled(_)
        | SchedulerError::Assembly(_)
        | SchedulerError::State(_)
        | SchedulerError::Io(_)
        | SchedulerError::ChannelClosed
        | SchedulerError::Internal(_) => ActionResult::Failed,
    }
}

pub(crate) fn of_action(error: &ActionError) -> ActionResult {
    match error {
        ActionError::NotFound(_) => ActionResult::JobGone,
        ActionError::UnmetGoal(_)
        | ActionError::Invalid(_)
        | ActionError::Conflict(_)
        | ActionError::Moving => ActionResult::NotApplicable,
        ActionError::State(_)
        | ActionError::Forbidden(_)
        | ActionError::Rename(_)
        | ActionError::Unanswered(_)
        | ActionError::Stopping => ActionResult::Failed,
    }
}

fn of_torrent(result: &Result<(), ActionError>) -> ActionResult {
    match result {
        Ok(()) => ActionResult::Applied,
        Err(error) => of_action(error),
    }
}

pub(crate) fn of_posting(error: &PostingError) -> ActionResult {
    match error {
        PostingError::JobNotFound(_) => ActionResult::JobGone,
        PostingError::JobState { .. } | PostingError::Disabled | PostingError::Unavailable => {
            ActionResult::NotApplicable
        }
        PostingError::SettingsInvalid(_)
        | PostingError::PlanInvalid(_)
        | PostingError::ProfileNotFound(_)
        | PostingError::Servers(_)
        | PostingError::Store(_)
        | PostingError::State(_)
        | PostingError::Task(_)
        | PostingError::Seed(_)
        | PostingError::Password(_)
        | PostingError::PasswordRandomness(_) => ActionResult::Failed,
    }
}

pub(crate) fn of_creation(error: &TorrentCreateError) -> ActionResult {
    match error {
        TorrentCreateError::JobNotFound(_) => ActionResult::JobGone,
        TorrentCreateError::NotTorrent(_)
        | TorrentCreateError::JobState { .. }
        | TorrentCreateError::Disabled
        | TorrentCreateError::Unavailable => ActionResult::NotApplicable,
        TorrentCreateError::Refused(_)
        | TorrentCreateError::Invalid(_)
        | TorrentCreateError::CopyInvalid(_)
        | TorrentCreateError::CopyNotAdded(_)
        | TorrentCreateError::CopyDifferent(_)
        | TorrentCreateError::FileUnreadable(..)
        | TorrentCreateError::Store(_)
        | TorrentCreateError::State(_)
        | TorrentCreateError::Task(_) => ActionResult::Failed,
    }
}

pub(crate) fn of_state(error: &StateError) -> ActionResult {
    match error {
        StateError::Io(_)
        | StateError::Database(_)
        | StateError::OutOfSpace(_)
        | StateError::Conflict(_)
        | StateError::Refused(_)
        | StateError::I2p(_)
        | StateError::Network(_)
        | StateError::Torrent(_)
        | StateError::TorrentRow(_)
        | StateError::ApiKey(_)
        | StateError::Server(_)
        | StateError::Schedule(_)
        | StateError::Confirmation(_)
        | StateError::Routing(_)
        | StateError::Vpn(_)
        | StateError::Share(_)
        | StateError::Setting(_)
        | StateError::Seal(_)
        | StateError::FeedVerdict(_)
        | StateError::Script(_)
        | StateError::TaskEnded(_)
        | StateError::NoRandomBytes(_) => ActionResult::Failed,
    }
}
