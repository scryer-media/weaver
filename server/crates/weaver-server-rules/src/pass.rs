// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one task that judges jobs. It wakes when a source or the rules change,
// takes a bounded number of jobs a turn, and sleeps when nothing is due.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, pending, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use tokio::sync::watch;
use tokio::task::JoinError;
use weaver_server_rules_store::{
    ActionResult, JobId, MAX_PAGE, NewAction, RulesStore, RulesStoreError,
};

use crate::facts::{FactMask, JobFacts};
use crate::judge::{JUDGE_CHUNK, JudgeStopped};
use crate::ledger::{Act, JudgedJob, Ledger, Match, Pairs};
use crate::plan::plan;
use crate::ports::{Clock, JobActions, JobSource, Planned};
use crate::ruleset::{RuleSet, grace_ms};
use crate::service::{RulesDatabase, Shared, blocking};
use crate::writes::{Rules, TurnWrites};

/// The most jobs one turn takes, over all sources.
pub const PASS_JOBS: usize = 200;
/// The most of those that did not change but are owed another look, so that
/// neither kind keeps the other waiting.
const OWED_JOBS: usize = PASS_JOBS / 2;

// How far one source was read.
struct Cursor {
    // None once the source is gone.
    signal: Option<watch::Receiver<u64>>,
    revision: u64,
    due: bool,
    // Whether it gave every job since the rules were loaded.
    swept: bool,
}

// Why a step ended early.
#[derive(Debug, thiserror::Error)]
enum PassError {
    // Tried again at the next change.
    #[error(transparent)]
    Store(#[from] RulesStoreError),
    #[error(transparent)]
    Judge(#[from] JudgeStopped),
    #[error("{asked} jobs were to be judged and {answered} were")]
    Unanswered { asked: usize, answered: usize },
    #[error(transparent)]
    Task(#[from] JoinError),
}

enum Step {
    Again,
    // Until something changes, or this time is reached.
    Wait(Option<i64>),
}

pub(crate) struct Pass<S, A, C, D> {
    shared: Arc<Shared<S, A, C, D>>,
    stop: watch::Receiver<bool>,
    rules_signal: watch::Receiver<u64>,
    // The rules changed since `set` was built.
    stale: bool,
    // None once the clock is gone.
    hours_signal: Option<watch::Receiver<u64>>,
    // The hour changed since the jobs were last looked at for it.
    new_hour: bool,
    cursors: Vec<Cursor>,
    // The source asked first in the next turn.
    first: usize,
    set: Option<RuleSet>,
    sets_built: u64,
    // None until the matches in the database were read.
    ledger: Option<Ledger>,
    // Whether every job is being judged by rules just loaded.
    sweeping: bool,
    writes: TurnWrites,
}

// The jobs of one turn.
struct Taken {
    jobs: BTreeMap<JobId, (u32, JobFacts)>,
    gone: Vec<JobId>,
}

impl<S, A, C, D> Pass<S, A, C, D>
where
    S: JobSource,
    A: JobActions,
    C: Clock,
    D: RulesDatabase,
{
    pub(crate) fn new(shared: Arc<Shared<S, A, C, D>>, stop: watch::Receiver<bool>) -> Self {
        let cursors = shared
            .sources
            .iter()
            .map(|source| Cursor {
                signal: Some(source.subscribe()),
                revision: 0,
                due: true,
                swept: false,
            })
            .collect();
        Self {
            rules_signal: shared.rules_changed.subscribe(),
            hours_signal: Some(shared.clock.hours()),
            new_hour: false,
            shared,
            stop,
            stale: true,
            cursors,
            first: 0,
            set: None,
            sets_built: 0,
            ledger: None,
            sweeping: false,
            writes: TurnWrites::default(),
        }
    }

    pub(crate) async fn run(mut self) {
        while !stopping(&self.stop) {
            // Marked before the work, so a change during it wakes the next.
            self.mark_signals();
            match self.step().await {
                Ok(Step::Again) => tokio::task::yield_now().await,
                Ok(Step::Wait(due_ms)) => {
                    #[cfg(test)]
                    self.shared.seen.settled();
                    self.wait(due_ms).await;
                }
                Err(PassError::Store(error)) => {
                    tracing::warn!(%error, "the rules service waits for its database");
                    #[cfg(test)]
                    self.shared.seen.settled();
                    // Not for a job's wait: one that is over would have it
                    // try without end.
                    self.wait(None).await;
                }
                Err(
                    error @ (PassError::Judge(_)
                    | PassError::Unanswered { .. }
                    | PassError::Task(_)),
                ) => {
                    tracing::error!(%error, "the rules service stopped");
                    return;
                }
            }
        }
    }

    fn mark_signals(&mut self) {
        let rules = take_up(&mut self.rules_signal);
        self.stale |= rules.changed;
        #[cfg(test)]
        let mut hours = u64::MAX;
        if let Some(signal) = &mut self.hours_signal {
            let taken = take_up(signal);
            self.new_hour |= taken.changed;
            #[cfg(test)]
            {
                hours = taken.value;
            }
        }
        #[cfg(test)]
        let mut sources = Vec::new();
        for cursor in &mut self.cursors {
            // One that is gone has nothing more to take up.
            #[cfg(test)]
            sources.push(u64::MAX);
            if let Some(signal) = &mut cursor.signal {
                let taken = take_up(signal);
                cursor.due |= taken.changed;
                #[cfg(test)]
                if let Some(seen) = sources.last_mut() {
                    *seen = taken.value;
                }
                if signal.has_changed().is_err() {
                    cursor.signal = None;
                    cursor.due = true;
                }
            }
        }
        #[cfg(test)]
        self.shared
            .seen
            .taking_up(rules.value, hours, sources, self.shared.clock.now_ms());
    }

    async fn wait(&mut self, due_ms: Option<i64>) {
        tokio::select! {
            _ = self.stop.changed() => {}
            _ = self.rules_signal.changed() => self.stale = true,
            () = rung(&mut self.hours_signal) => self.new_hour = true,
            () = any_changed(&mut self.cursors) => {}
            () = reached(&self.shared.clock, due_ms) => {}
        }
    }

    async fn step(&mut self) -> Result<Step, PassError> {
        if !self.writes.is_empty() {
            self.flush().await?;
        }
        if self.stale {
            self.load_rules().await?;
        }
        if std::mem::take(&mut self.new_hour)
            && let (Some(set), Some(ledger)) = (&self.set, &mut self.ledger)
            && set.reads_hours()
        {
            ledger.note_hour();
        }
        if !self.shared.sources.iter().all(JobSource::ready) {
            return Ok(Step::Wait(None));
        }
        if !self.due(self.shared.clock.now_ms()) {
            return Ok(Step::Wait(self.ledger.as_ref().and_then(Ledger::next_due)));
        }
        self.turn().await?;
        Ok(Step::Again)
    }

    fn due(&self, now_ms: i64) -> bool {
        let (Some(set), Some(ledger)) = (&self.set, &self.ledger) else {
            return false;
        };
        // With no rule to judge by and no match to end, no job matters. Every
        // job is taken again when that changes.
        if set.rules.is_empty() && ledger.no_matches() {
            return false;
        }
        ledger.owes(now_ms) || self.cursors.iter().any(|cursor| cursor.due)
    }

    async fn load_rules(&mut self) -> Result<(), PassError> {
        if self.ledger.is_none() {
            let store = self.shared.store.clone();
            self.ledger = Some(blocking(move || load_matches(&store)).await??);
        }
        let store = self.shared.store.clone();
        let (rows, sources) = blocking(move || {
            let rows = store.rules()?;
            Ok::<_, RulesStoreError>((rows, store.loaded_sources()?))
        })
        .await??;
        let (engine, refused) = self.shared.judge.build(sources).await?;
        self.sets_built += 1;
        self.set = Some(RuleSet::new(engine, &rows, self.sets_built));
        if let Some(ledger) = &mut self.ledger {
            let confirmed = std::mem::take(&mut *self.shared.confirmed());
            ledger.take_rules(&rows, confirmed, &mut self.writes);
            self.shared.board().load(refused, ledger.standing());
        }
        for cursor in &mut self.cursors {
            cursor.revision = 0;
            cursor.due = true;
            cursor.swept = false;
        }
        self.sweeping = true;
        self.stale = false;
        if self.writes.is_empty() {
            Ok(())
        } else {
            self.flush().await
        }
    }

    // Takes the jobs that are due, judges them and acts on what comes of it.
    async fn turn(&mut self) -> Result<(), PassError> {
        let (Some(set), Some(ledger)) = (&mut self.set, &mut self.ledger) else {
            return Ok(());
        };
        let wanted = set.wanted();
        let taken_ms = self.shared.clock.now_ms();
        let taken = take(
            &self.shared.sources,
            &mut self.cursors,
            self.first,
            set,
            ledger,
            wanted,
            taken_ms,
        );
        self.first = (self.first + 1) % self.cursors.len().max(1);
        #[cfg(test)]
        self.shared.seen.turn(taken.jobs.len());
        for job in taken.gone {
            if ledger.forget(job) {
                self.writes.removed_jobs.push(job);
            }
        }

        let mut jobs = Vec::with_capacity(taken.jobs.len());
        let mut asks = Vec::with_capacity(taken.jobs.len());
        for (id, (source, facts)) in taken.jobs {
            let prints = facts.prints(wanted);
            let rules = ledger.select(set, id, &prints, taken_ms);
            jobs.push(JudgedJob {
                id,
                source,
                prints,
                judged: Vec::new(),
            });
            asks.push((facts, rules));
        }

        // A job no rule is to judge is not sent.
        let due: Vec<_> = jobs
            .iter_mut()
            .zip(asks)
            .filter(|(_, (_, rules))| !rules.is_empty())
            .collect();
        let mut due = due.into_iter();
        while !due.as_slice().is_empty() {
            let (chunk, asked): (Vec<_>, Vec<_>) = due
                .by_ref()
                .take(JUDGE_CHUNK)
                .map(|(job, (facts, rules))| {
                    #[cfg(test)]
                    self.shared.seen.judged(job.id, &rules);
                    (job, (facts.to_input(), rules))
                })
                .unzip();
            let answers = self
                .shared
                .judge
                .judge(&set.engine, set.revision, asked)
                .await?;
            if answers.len() != chunk.len() {
                return Err(PassError::Unanswered {
                    asked: chunk.len(),
                    answered: answers.len(),
                });
            }
            for (job, judged) in chunk.into_iter().zip(answers) {
                job.judged = judged;
            }
            // Nothing is done by rules that changed meanwhile. The next set
            // starts over with every job.
            if stopping(&self.stop) || self.rules_signal.has_changed().unwrap_or(true) {
                return Ok(());
            }
        }
        // A turn that judged nothing is held to the same.
        if stopping(&self.stop) || self.rules_signal.has_changed().unwrap_or(true) {
            return Ok(());
        }

        let total = self.shared.sources.iter().map(JobSource::len).sum();
        let now_ms = self.shared.clock.now_ms();
        let acts = ledger.settle(set, jobs, total, now_ms, &mut self.writes);
        if !acts.is_empty() {
            act(&self.shared, ledger, acts, now_ms, &mut self.writes).await;
        }
        if self.sweeping && self.cursors.iter().all(|cursor| cursor.swept) {
            self.sweeping = false;
            ledger.note_missing(set);
        }
        self.shared.board().stand(ledger.standing());
        if self.writes.is_empty() {
            Ok(())
        } else {
            self.flush().await
        }
    }

    // Writes what is to be written. What the database could not take stays.
    async fn flush(&mut self) -> Result<(), PassError> {
        let writes = std::mem::take(&mut self.writes);
        // Held off while a rule goes back to a dry run, so that no change of
        // the operator's is undone.
        let changes = if writes.mass_matched.is_empty() {
            None
        } else {
            Some(Arc::clone(&self.shared.changes).lock_owned().await)
        };
        let store = self.shared.store.clone();
        let now_ms = self.shared.clock.now_ms();
        let (left, written) = blocking(move || {
            let _changes = changes;
            writes.commit(&store, now_ms)
        })
        .await?;
        self.writes = left;
        match written? {
            Rules::AsJudged => {}
            Rules::Changed => self.stale = true,
        }
        Ok(())
    }
}

struct TakenUp {
    changed: bool,
    #[cfg(test)]
    value: u64,
}

// Marks a signal as seen, and says whether it had rung since the last time.
fn take_up(signal: &mut watch::Receiver<u64>) -> TakenUp {
    let value = signal.borrow_and_update();
    TakenUp {
        changed: value.has_changed(),
        #[cfg(test)]
        value: *value,
    }
}

fn stopping(stop: &watch::Receiver<bool>) -> bool {
    // Closed when the service is gone.
    *stop.borrow() || stop.has_changed().is_err()
}

// Rings when a signal does, or closes, after which it is none and never rings.
async fn rung(signal: &mut Option<watch::Receiver<u64>>) {
    let Some(open) = signal else {
        return pending().await;
    };
    if open.changed().await.is_err() {
        *signal = None;
    }
}

// Ends when the time is reached, and never without one.
async fn reached<C: Clock>(clock: &C, due_ms: Option<i64>) {
    match due_ms {
        Some(due_ms) => clock.until(due_ms).await,
        None => pending().await,
    }
}

// Rings when any source does, or is gone.
async fn any_changed(cursors: &mut [Cursor]) {
    type Ring<'c> = Pin<Box<dyn Future<Output = ()> + Send + 'c>>;
    let mut rings: Vec<Ring<'_>> = cursors
        .iter_mut()
        .map(|cursor| -> Ring<'_> {
            Box::pin(async move {
                rung(&mut cursor.signal).await;
                cursor.due = true;
            })
        })
        .collect();
    poll_fn(|cx| {
        if rings
            .iter_mut()
            .any(|ring| ring.as_mut().poll(cx).is_ready())
        {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

// The matches in the database, a page at a time.
fn load_matches<D: RulesDatabase>(store: &RulesStore<D>) -> Result<Ledger, RulesStoreError> {
    let rows = store.rules()?;
    let mut pairs = Pairs::default();
    for row in &rows {
        let mut after = None;
        loop {
            let page = store.candidates_page(row.id, after, MAX_PAGE)?;
            after = page.last().map(|candidate| candidate.job_id);
            let last = page.len() < MAX_PAGE as usize;
            for candidate in page {
                let state = Match::of_stored(&candidate, grace_ms(row));
                pairs.insert(row.id, candidate.job_id, state);
            }
            if last {
                break;
            }
        }
    }
    Ok(Ledger::new(pairs, &rows))
}

// The jobs of one turn: those owed another look by `now_ms`, those that may be
// gone, those not looked at this hour and those that changed, no more than
// `PASS_JOBS` in all.
fn take<S: JobSource>(
    sources: &[S],
    cursors: &mut [Cursor],
    first: usize,
    set: &RuleSet,
    ledger: &mut Ledger,
    wanted: FactMask,
    now_ms: i64,
) -> Taken {
    let mut owed = ledger.owed(set, OWED_JOBS, now_ms);
    let missing = ledger.take_missing(OWED_JOBS - owed.len());
    let hourly = ledger.take_hourly(OWED_JOBS - owed.len() - missing.len());
    owed.extend(hourly);
    let mut left = PASS_JOBS - owed.len() - missing.len();

    let mut jobs = BTreeMap::new();
    let mut gone = Vec::new();
    let turned = (first..sources.len()).chain(0..first);
    for at in turned {
        let cursor = &mut cursors[at];
        if !cursor.due || left == 0 {
            continue;
        }
        let changed = sources[at].changed_since(cursor.revision, wanted, left);
        cursor.revision = changed.revision;
        cursor.due = changed.more;
        cursor.swept |= !changed.more;
        left = left.saturating_sub(changed.jobs.len());
        gone.extend(changed.removed);
        for facts in changed.jobs {
            owed.remove(&facts.id);
            jobs.insert(facts.id, (at as u32, facts));
        }
    }

    let mut by_source: BTreeMap<u32, Vec<JobId>> = BTreeMap::new();
    for (job, source) in owed {
        by_source.entry(source).or_default().push(job);
    }
    for (source, ids) in by_source {
        let found = sources[source as usize].facts_of(&ids, wanted);
        let mut lost: BTreeSet<JobId> = ids.into_iter().collect();
        for facts in found {
            lost.remove(&facts.id);
            jobs.insert(facts.id, (source, facts));
        }
        for job in lost {
            ledger.let_be(job);
        }
    }

    if !missing.is_empty() {
        let mut lost: BTreeSet<JobId> = missing.iter().copied().collect();
        for source in sources {
            for facts in source.facts_of(&missing, FactMask::EMPTY) {
                lost.remove(&facts.id);
            }
        }
        gone.extend(lost);
    }
    Taken { jobs, gone }
}

// Applies what the rules decided and notes each job as acted on, whatever
// came of it.
async fn act<S, A: JobActions, C: Clock, D>(
    shared: &Shared<S, A, C, D>,
    ledger: &mut Ledger,
    acts: Vec<Act>,
    now_ms: i64,
    writes: &mut TurnWrites,
) {
    let mut planned = Vec::new();
    let mut owners = Vec::new();
    for act in &acts {
        for (owner, action) in plan(&act.decided) {
            owners.push(owner);
            planned.push(Planned {
                rule: owner.0,
                job: act.job,
                action,
            });
        }
    }
    let results = if planned.is_empty() {
        Vec::new()
    } else {
        let acted = acts
            .iter()
            .flat_map(|act| act.decided.iter().map(|(owner, _)| (*owner, act.job)))
            .map(|(owner, job)| Match::Acted.candidate(owner, job, now_ms))
            .collect();
        shared.actions.apply(planned.clone(), acted).await
    };
    let at_ms = shared.clock.now_ms();
    // One left without an answer is taken as failed.
    let results = results
        .into_iter()
        .chain(std::iter::repeat(ActionResult::Failed));
    for (((rule_id, revision), planned), result) in owners.into_iter().zip(planned).zip(results) {
        let (kind, value) = planned.action.into();
        writes.actions.push(NewAction {
            rule_id,
            revision,
            job_id: planned.job,
            kind,
            value,
            result,
            at_ms,
        });
    }
    for act in acts {
        for (owner, _) in act.decided {
            ledger.note(owner, act.job, Match::Acted, now_ms, writes);
        }
    }
}
