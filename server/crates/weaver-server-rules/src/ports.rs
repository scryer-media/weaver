// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the service needs of the rest of the server: jobs to judge, a way to
// change one, and the time.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use weaver_rules::job::RateLimit;
use weaver_server_rules_store::{ActionKind, ActionResult, ActionValue, Candidate, JobId, RuleId};

use crate::facts::{FactMask, JobFacts};

pub trait JobSource: Send + Sync + 'static {
    /// Rings when any job may have changed, and when the source gets ready.
    fn subscribe(&self) -> tokio::sync::watch::Receiver<u64>;
    /// False until the source holds every job (start-up).
    fn ready(&self) -> bool;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Jobs changed after `revision`, at most `limit`, gathering only the
    /// entries in `wanted`.
    ///
    /// - `revision == 0` asks for every job. The answer's revision is asked
    ///   with next, until `more` is false.
    /// - `removed` may omit a job removed long ago: once every source has given
    ///   all its jobs from revision 0, the service drops those no source has.
    /// - The source may pace its own rings. A change it has not rung for yet is
    ///   taken up with the next ring.
    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed;
    /// The jobs of `ids` that exist, gathering only the entries in `wanted`.
    fn facts_of(&self, ids: &[JobId], wanted: FactMask) -> Vec<JobFacts>;
}

// Sources of several kinds go in one list behind a shared pointer.
impl<T: JobSource + ?Sized> JobSource for Arc<T> {
    fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        (**self).subscribe()
    }

    fn ready(&self) -> bool {
        (**self).ready()
    }

    fn len(&self) -> usize {
        (**self).len()
    }

    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed {
        (**self).changed_since(revision, wanted, limit)
    }

    fn facts_of(&self, ids: &[JobId], wanted: FactMask) -> Vec<JobFacts> {
        (**self).facts_of(ids, wanted)
    }
}

pub struct Changed {
    /// What to ask with next.
    pub revision: u64,
    pub jobs: Vec<JobFacts>,
    pub removed: Vec<JobId>,
    /// Whether more jobs changed than fitted.
    pub more: bool,
}

pub trait JobActions: Send + Sync + 'static {
    /// Applies each in order and answers for each. Never panics on a job that
    /// is gone. `acted` are the matches this acts on, as they stand once it is
    /// done. What may be done once alone and goes on after the answer is stored
    /// together with those of its job.
    fn apply(
        &self,
        planned: Vec<Planned>,
        acted: Vec<Candidate>,
    ) -> impl Future<Output = Vec<ActionResult>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    /// The rule that decided it.
    pub rule: RuleId,
    pub job: JobId,
    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    AddTag(Arc<str>),
    RemoveTag(Arc<str>),
    SetUploadLimit(RateLimit),
    SetDownloadLimit(RateLimit),
    Pause,
    Resume,
    StopSeeding,
    RunScript(Arc<str>),
    SearchCrossSeeds,
}

// A limit taken away is recorded as 0.
fn rate(limit: RateLimit) -> ActionValue {
    ActionValue::Uint(match limit {
        RateLimit::None => 0,
        RateLimit::BytesPerSecond(rate) => rate.get(),
    })
}

impl From<Action> for (ActionKind, ActionValue) {
    fn from(action: Action) -> Self {
        let text = |text: Arc<str>| ActionValue::Text(text.as_ref().to_owned());
        match action {
            Action::AddTag(tag) => (ActionKind::AddTag, text(tag)),
            Action::RemoveTag(tag) => (ActionKind::RemoveTag, text(tag)),
            Action::SetUploadLimit(limit) => (ActionKind::SetUploadLimit, rate(limit)),
            Action::SetDownloadLimit(limit) => (ActionKind::SetDownloadLimit, rate(limit)),
            Action::Pause => (ActionKind::Pause, ActionValue::None),
            Action::Resume => (ActionKind::Resume, ActionValue::None),
            Action::StopSeeding => (ActionKind::StopSeeding, ActionValue::None),
            Action::RunScript(name) => (ActionKind::RunScript, text(name)),
            Action::SearchCrossSeeds => (ActionKind::SearchCrossSeeds, ActionValue::None),
        }
    }
}

pub trait Clock: Send + Sync + 'static {
    /// Milliseconds since the Unix epoch.
    fn now_ms(&self) -> i64;
    /// Rings when the hour changes.
    fn hours(&self) -> tokio::sync::watch::Receiver<u64>;
    /// Resolves once `now_ms` may have reached `due_ms`. The caller reads the
    /// time again: a machine's clock may be set, or run apart from the timer.
    fn until(&self, due_ms: i64) -> impl Future<Output = ()> + Send {
        let left = due_ms.saturating_sub(self.now_ms());
        tokio::time::sleep(Duration::from_millis(u64::try_from(left).unwrap_or(0)))
    }
}
