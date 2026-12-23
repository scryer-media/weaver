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
use weaver_server_pipeline::SchedulerHandle;
use weaver_server_rules::{Action, JobActions, Planned};
use weaver_server_rules_store::{ActionResult, JobId as RuleJobId, RuleId};
use weaver_server_settings::tags::{TagsQueries, clean_tag};
use weaver_server_torrents::torrents::service::batch::Outcome;
use weaver_server_torrents::torrents::service::{ActionError, TorrentService, TorrentSetting};

use crate::queue_id;

/// Runs a script of the operator's for a job, for the rule that decided it.
pub trait RuleScripts: Send + Sync + 'static {
    fn run(
        &self,
        job: RuleJobId,
        rule: RuleId,
        instance_id: Arc<str>,
    ) -> impl Future<Output = ActionResult> + Send;
}

pub struct Actions<S> {
    scheduler: SchedulerHandle,
    // None while torrents are off.
    torrents: Option<TorrentService>,
    db: Database,
    scripts: S,
}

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
    scripts: Vec<(usize, RuleJobId, RuleId, Arc<str>)>,
}

impl Kinds {
    fn of(planned: Vec<Planned>) -> Self {
        let mut kinds = Self::default();
        for (place, Planned { rule, job, action }) in planned.into_iter().enumerate() {
            let at = (place, queue_id(job));
            match action {
                Action::AddTag(tag) => kinds.add_tags.entry(tag).or_default().push(at),
                Action::RemoveTag(tag) => kinds.remove_tags.entry(tag).or_default().push(at),
                Action::SetUploadLimit(limit) => kinds.upload_limits.push((at, limit)),
                Action::SetDownloadLimit(limit) => kinds.download_limits.push((at, limit)),
                Action::Pause => kinds.pauses.push(at),
                Action::Resume => kinds.resumes.push(at),
                Action::StopSeeding => kinds.stops.push(at),
                Action::RunScript(instance) => kinds.scripts.push((place, job, rule, instance)),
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

impl<S: RuleScripts> Actions<S> {
    pub fn new(
        scheduler: SchedulerHandle,
        torrents: Option<TorrentService>,
        db: Database,
        scripts: S,
    ) -> Self {
        Self {
            scheduler,
            torrents,
            db,
            scripts,
        }
    }

    // The jobs of `ids` in the queue that are not torrents.
    fn queued(&self, ids: impl Iterator<Item = JobId>) -> BTreeSet<JobId> {
        self.scheduler
            .state()
            .read_queue(|queue| ids.filter(|id| queue.row(*id).is_some()).collect())
    }

    async fn pause(&self, jobs: Vec<At>, paused: bool, answers: &mut Answers) {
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
        answers: &mut Answers,
    ) {
        if tags.is_empty() {
            return;
        }
        // The tags' own call passes over an id of no job without a word.
        let named: BTreeSet<JobId> = tags.values().flatten().map(|(_, id)| *id).collect();
        let mut here = self.queued(named.iter().copied());
        if let Some(torrents) = &self.torrents {
            let rows = torrents.snapshot().rows_of(&named);
            here.extend(rows.iter().map(|row| row.view.job_id));
        }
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
            for (tag, jobs) in writes {
                let ids: Vec<JobId> = jobs.iter().map(|(_, id)| *id).collect();
                let written = match change {
                    TagChange::Add => db.add_job_tags(&ids, [tag.as_str()]),
                    TagChange::Remove => db.remove_job_tags(&ids, [tag.as_str()]),
                };
                let result = match &written {
                    Ok(()) => ActionResult::Applied,
                    Err(error) => of_state(error),
                };
                results.extend(jobs.into_iter().map(|(place, _)| (place, result)));
            }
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
        answers: &mut Answers,
    ) -> (Option<&TorrentService>, Vec<At>) {
        let jobs: Vec<At> = jobs.collect();
        let queued = self.queued(jobs.iter().map(|(_, id)| *id));
        let mut torrents = Vec::new();
        for (place, id) in jobs {
            if queued.contains(&id) {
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
        answers: &mut Answers,
    ) {
        let (Some(service), named) = self.torrents_of(limits.iter().map(|(at, _)| *at), answers)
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

    async fn stop_seeding(&self, jobs: Vec<At>, answers: &mut Answers) {
        let (Some(service), named) = self.torrents_of(jobs.into_iter(), answers) else {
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
}

impl<S: RuleScripts> JobActions for Actions<S> {
    async fn apply(&self, planned: Vec<Planned>) -> Vec<ActionResult> {
        // One nothing answers for has failed.
        let mut answers = Answers(vec![ActionResult::Failed; planned.len()]);
        let kinds = Kinds::of(planned);
        self.tag(TagChange::Add, kinds.add_tags, &mut answers).await;
        self.tag(TagChange::Remove, kinds.remove_tags, &mut answers)
            .await;
        self.limit(Direction::Upload, kinds.upload_limits, &mut answers)
            .await;
        self.limit(Direction::Download, kinds.download_limits, &mut answers)
            .await;
        self.pause(kinds.pauses, true, &mut answers).await;
        self.pause(kinds.resumes, false, &mut answers).await;
        self.stop_seeding(kinds.stops, &mut answers).await;
        // Last, so a script finds the job as its rules left it.
        for (place, job, rule, instance) in kinds.scripts {
            answers.put(place, self.scripts.run(job, rule, instance).await);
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
        | SchedulerError::Internal(_)
        | SchedulerError::Other(_) => ActionResult::Failed,
    }
}

pub(crate) fn of_action(error: &ActionError) -> ActionResult {
    match error {
        ActionError::NotFound(_) => ActionResult::JobGone,
        ActionError::UnmetGoal(_) | ActionError::Invalid(_) | ActionError::Conflict(_) => {
            ActionResult::NotApplicable
        }
        ActionError::State(_) | ActionError::Forbidden(_) | ActionError::Rename(_) => {
            ActionResult::Failed
        }
    }
}

fn of_torrent(result: &Result<(), ActionError>) -> ActionResult {
    match result {
        Ok(()) => ActionResult::Applied,
        Err(error) => of_action(error),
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
        | StateError::Network(_) => ActionResult::Failed,
    }
}
