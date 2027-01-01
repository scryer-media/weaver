// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The service over fake jobs, fake actions and a hand-stepped clock, with the
// real store on a database in memory.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Semaphore, watch};
use weaver_rules::job::{Job, JobFact, JobField, Unmeasured};
use weaver_rules::{Family, Limits, Observation, Scalar};
use weaver_server_composition::Database;
use weaver_server_rules_store::{
    Action as DoneAction, ActionFilter, ActionResult, Candidate, CandidateState, JobId, RuleId,
    RuleMode, RuleRow, RulesStore,
};

use crate::facts::{FactMask, JobFacts};
use crate::judge::NewSource;
use crate::ports::{Action, Changed, Clock, JobActions, JobSource, Planned};
use crate::service::{RuleLimits, RulesService};

mod measure;
mod operations;
mod passes;
mod units;
mod waits;

// What a test sees of the pass: which rings it took up before it last found
// nothing due, and what each turn did.
#[derive(Default)]
pub(crate) struct Seen {
    taking_up: Mutex<Rings>,
    settled: watch::Sender<Option<Rings>>,
    turns: Mutex<Vec<usize>>,
    judged: Mutex<Vec<(JobId, RuleId)>>,
}

#[derive(Debug, Clone, Default)]
struct Rings {
    rules: u64,
    hours: u64,
    sources: Vec<u64>,
    // The time as it began to look.
    at_ms: i64,
}

impl Seen {
    pub(crate) fn taking_up(&self, rules: u64, hours: u64, sources: Vec<u64>, at_ms: i64) {
        *self.taking_up.lock().unwrap() = Rings {
            rules,
            hours,
            sources,
            at_ms,
        };
    }

    pub(crate) fn settled(&self) {
        let rings = self.taking_up.lock().unwrap().clone();
        self.settled.send_replace(Some(rings));
    }

    pub(crate) fn turn(&self, jobs: usize) {
        self.turns.lock().unwrap().push(jobs);
    }

    pub(crate) fn judged(&self, job: JobId, rules: &[weaver_rules::RuleId]) {
        self.judged
            .lock()
            .unwrap()
            .extend(rules.iter().map(|rule| (job, RuleId(rule.0))));
    }
}

type Value = Observation<Scalar, Unmeasured>;

#[derive(Clone)]
enum Entry {
    Field(JobField, Scalar),
    Fact(JobFact, Value),
}

struct FakeJob {
    changed: u64,
    // The last of an entry stands.
    entries: Vec<Entry>,
}

#[derive(Default)]
struct Jobs {
    revision: u64,
    ready: bool,
    jobs: HashMap<JobId, FakeJob>,
    // By the revision each last changed at.
    order: BTreeMap<u64, JobId>,
    removed: Vec<(u64, JobId)>,
}

struct FakeSource {
    jobs: Mutex<Jobs>,
    signal: Mutex<watch::Sender<u64>>,
    // How often it was asked for jobs.
    asked: AtomicUsize,
}

impl FakeSource {
    fn new(ready: bool) -> Arc<Self> {
        Arc::new(Self {
            jobs: Mutex::new(Jobs {
                ready,
                ..Jobs::default()
            }),
            signal: Mutex::new(watch::channel(0).0),
            asked: AtomicUsize::new(0),
        })
    }

    fn ring(&self) {
        self.signal.lock().unwrap().send_modify(|count| *count += 1);
    }

    fn rung(&self) -> u64 {
        *self.signal.lock().unwrap().borrow()
    }

    // Closes the signal the service listens to.
    fn go_silent(&self) {
        *self.signal.lock().unwrap() = watch::channel(0).0;
    }

    fn get_ready(&self) {
        self.jobs.lock().unwrap().ready = true;
        self.ring();
    }

    // Changes a job, or makes it, without ringing.
    fn put(&self, job: u64, entries: &[Entry]) {
        let mut jobs = self.jobs.lock().unwrap();
        jobs.revision += 1;
        let (revision, id) = (jobs.revision, JobId(job));
        let known = jobs.jobs.entry(id).or_insert_with(|| FakeJob {
            changed: 0,
            entries: Vec::new(),
        });
        let before = std::mem::replace(&mut known.changed, revision);
        known.entries.extend(entries.iter().cloned());
        jobs.order.remove(&before);
        jobs.order.insert(revision, id);
    }

    fn set(&self, job: u64, entries: &[Entry]) {
        self.put(job, entries);
        self.ring();
    }

    fn remove_quietly(&self, job: u64) {
        let mut jobs = self.jobs.lock().unwrap();
        jobs.revision += 1;
        let revision = jobs.revision;
        if let Some(gone) = jobs.jobs.remove(&JobId(job)) {
            jobs.order.remove(&gone.changed);
        }
        jobs.removed.push((revision, JobId(job)));
    }

    fn remove(&self, job: u64) {
        self.remove_quietly(job);
        self.ring();
    }
}

fn gather(id: JobId, job: &FakeJob, wanted: FactMask) -> JobFacts {
    let mut facts = JobFacts::new(id);
    for entry in &job.entries {
        match entry {
            Entry::Field(field, value) if wanted.has_field(*field) => {
                facts.field(*field, value.clone());
            }
            Entry::Fact(fact, value) if wanted.has_fact(*fact) => facts.fact(*fact, value.clone()),
            Entry::Field(..) | Entry::Fact(..) => {}
        }
    }
    facts
}

impl JobSource for FakeSource {
    fn subscribe(&self) -> watch::Receiver<u64> {
        self.signal.lock().unwrap().subscribe()
    }

    fn ready(&self) -> bool {
        self.jobs.lock().unwrap().ready
    }

    fn len(&self) -> usize {
        self.jobs.lock().unwrap().jobs.len()
    }

    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let jobs = self.jobs.lock().unwrap();
        let mut changed = jobs.order.range(revision + 1..);
        let given: Vec<_> = changed.by_ref().take(limit).collect();
        let more = changed.next().is_some();
        let reached = match (more, given.last()) {
            (true, Some((reached, _))) => **reached,
            (true, None) => revision,
            (false, _) => jobs.revision,
        };
        Changed {
            revision: reached,
            jobs: given
                .iter()
                .map(|(_, id)| gather(**id, &jobs.jobs[*id], wanted))
                .collect(),
            removed: jobs
                .removed
                .iter()
                .filter(|(at, _)| *at > revision && *at <= reached)
                .map(|(_, job)| *job)
                .collect(),
            more,
        }
    }

    fn facts_of(&self, ids: &[JobId], wanted: FactMask) -> Vec<JobFacts> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let jobs = self.jobs.lock().unwrap();
        ids.iter()
            .filter_map(|id| Some(gather(*id, jobs.jobs.get(id)?, wanted)))
            .collect()
    }
}

#[derive(Default)]
struct Applied {
    // Each call's.
    calls: Mutex<Vec<Vec<Planned>>>,
    // The matches every call was given.
    acted: Mutex<Vec<Candidate>>,
    // What to answer for a job, when not that it was applied.
    answers: Mutex<HashMap<JobId, ActionResult>>,
    // When set, a call says it began and waits to be let on.
    gate: Mutex<Option<Arc<Gate>>>,
}

struct Gate {
    begun: Semaphore,
    go_on: Semaphore,
}

#[derive(Clone, Default)]
struct FakeActions(Arc<Applied>);

impl FakeActions {
    fn calls(&self) -> Vec<Vec<Planned>> {
        self.0.calls.lock().unwrap().clone()
    }

    fn all(&self) -> Vec<Planned> {
        self.calls().concat()
    }

    fn acted(&self) -> Vec<Candidate> {
        self.0.acted.lock().unwrap().clone()
    }

    fn answer(&self, job: u64, result: ActionResult) {
        self.0.answers.lock().unwrap().insert(JobId(job), result);
    }

    fn close_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate {
            begun: Semaphore::new(0),
            go_on: Semaphore::new(0),
        });
        *self.0.gate.lock().unwrap() = Some(Arc::clone(&gate));
        gate
    }
}

impl JobActions for FakeActions {
    async fn apply(&self, planned: Vec<Planned>, acted: Vec<Candidate>) -> Vec<ActionResult> {
        let gate = self.0.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.begun.add_permits(1);
            gate.go_on.acquire().await.unwrap().forget();
        }
        let results = {
            let answers = self.0.answers.lock().unwrap();
            planned
                .iter()
                .map(|planned| {
                    let answer = answers.get(&planned.job);
                    answer.copied().unwrap_or(ActionResult::Applied)
                })
                .collect()
        };
        self.0.calls.lock().unwrap().push(planned);
        self.0.acted.lock().unwrap().extend(acted);
        results
    }
}

#[derive(Clone)]
struct StepClock {
    now_ms: watch::Sender<i64>,
    hours: watch::Sender<u64>,
}

impl StepClock {
    fn set(&self, now_ms: i64) {
        self.now_ms.send_replace(now_ms);
    }

    fn next_hour(&self) {
        self.hours.send_modify(|hour| *hour += 1);
    }
}

impl Clock for StepClock {
    fn now_ms(&self) -> i64 {
        *self.now_ms.borrow()
    }

    fn hours(&self) -> watch::Receiver<u64> {
        self.hours.subscribe()
    }

    fn until(&self, due_ms: i64) -> impl Future<Output = ()> + Send {
        let mut now_ms = self.now_ms.subscribe();
        async move {
            // It does not close while the clock is there.
            let _ = now_ms.wait_for(|now_ms| *now_ms >= due_ms).await;
        }
    }
}

type Service = RulesService<Arc<FakeSource>, FakeActions, StepClock, Database>;

struct Bench {
    service: Service,
    sources: Vec<Arc<FakeSource>>,
    actions: FakeActions,
    clock: StepClock,
    store: RulesStore<Database>,
}

// Time enough on any machine: a test is not to depend on how fast a rule is
// judged.
fn limits() -> Limits {
    Limits {
        eval_time: Duration::from_secs(3_600),
        ..Job::limits()
    }
}

fn open_store() -> RulesStore<Database> {
    RulesStore::new(Database::open_in_memory().unwrap())
}

impl Bench {
    // One ready source with no jobs.
    async fn new() -> Self {
        Self::over(vec![FakeSource::new(true)], open_store(), limits())
    }

    fn over(sources: Vec<Arc<FakeSource>>, store: RulesStore<Database>, limits: Limits) -> Self {
        Self::over_at(sources, store, limits, 1_000)
    }

    fn over_at(
        sources: Vec<Arc<FakeSource>>,
        store: RulesStore<Database>,
        limits: Limits,
        now_ms: i64,
    ) -> Self {
        let actions = FakeActions::default();
        let clock = StepClock {
            now_ms: watch::channel(now_ms).0,
            hours: watch::channel(0).0,
        };
        let service = RulesService::start_with(
            sources.clone(),
            actions.clone(),
            clock.clone(),
            store.clone(),
            limits,
        )
        .unwrap();
        Self {
            service,
            sources,
            actions,
            clock,
            store,
        }
    }

    // The same jobs and database under a new service.
    async fn restart(self) -> Self {
        self.service.shutdown().await.unwrap();
        let now_ms = self.clock.now_ms();
        Self::over_at(self.sources, self.store, limits(), now_ms)
    }

    fn jobs(&self) -> &FakeSource {
        &self.sources[0]
    }

    // Waits until the pass took up every change made before this call and
    // found nothing more due.
    async fn settle(&self) {
        let shared = self.service.shared();
        let rules = *shared.rules_changed.borrow();
        let hours = *self.clock.hours.borrow();
        let sources: Vec<u64> = self.sources.iter().map(|source| source.rung()).collect();
        shared
            .seen
            .settled
            .subscribe()
            .wait_for(|settled| {
                settled.as_ref().is_some_and(|settled| {
                    settled.rules >= rules
                        && settled.hours >= hours
                        && settled
                            .sources
                            .iter()
                            .zip(&sources)
                            .all(|(seen, rung)| seen >= rung)
                })
            })
            .await
            .unwrap();
    }

    // Sets the time to when a wait ends, and waits until the pass, woken by
    // that alone, found nothing more due.
    async fn wait_out(&self, now_ms: i64) {
        self.clock.set(now_ms);
        self.service
            .shared()
            .seen
            .settled
            .subscribe()
            .wait_for(|settled| {
                settled
                    .as_ref()
                    .is_some_and(|settled| settled.at_ms >= now_ms)
            })
            .await
            .unwrap();
    }

    async fn db<T: Send + 'static>(
        &self,
        call: impl FnOnce(&RulesStore<Database>) -> T + Send + 'static,
    ) -> T {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || call(&store))
            .await
            .unwrap()
    }

    async fn add_capped(&self, name: &str, rego: &str, cap: u32) -> RuleRow {
        self.add_waiting(name, rego, cap, 0).await
    }

    async fn add_waiting(&self, name: &str, rego: &str, cap: u32, grace_seconds: u32) -> RuleRow {
        let limits = RuleLimits {
            max_actions_per_run: NonZeroU32::new(cap).unwrap(),
            grace_seconds,
        };
        self.service
            .create(name.to_owned(), NewSource::Rego(rego.to_owned()), limits)
            .await
            .unwrap()
    }

    async fn add(&self, name: &str, rego: &str) -> RuleRow {
        self.add_capped(name, rego, 1_000).await
    }

    // Enables a rule without waiting for what comes of it.
    async fn confirm(&self, id: RuleId) -> RuleRow {
        self.settle().await;
        let counts = self.service.enable_counts(id).await.unwrap();
        self.service
            .confirm_enable(id, counts.revision, counts.matches)
            .await
            .unwrap()
    }

    async fn enable(&self, id: RuleId) -> RuleRow {
        let row = self.confirm(id).await;
        self.settle().await;
        row
    }

    async fn add_enabled(&self, name: &str, rego: &str) -> RuleId {
        let id = self.add(name, rego).await.id;
        self.enable(id).await;
        id
    }

    async fn rule(&self, id: RuleId) -> RuleRow {
        self.db(move |store| store.rule(id).unwrap()).await
    }

    async fn mode(&self, id: RuleId) -> RuleMode {
        self.rule(id).await.mode
    }

    async fn candidates(&self, id: RuleId) -> Vec<Candidate> {
        self.db(move |store| store.candidates_page(id, None, 200).unwrap())
            .await
    }

    async fn pairs(&self, id: RuleId) -> Vec<(u64, CandidateState)> {
        self.candidates(id)
            .await
            .into_iter()
            .map(|candidate| (candidate.job_id.0, candidate.state))
            .collect()
    }

    // Everything done, oldest first.
    async fn done(&self) -> Vec<DoneAction> {
        let mut done = self
            .db(|store| store.actions_page(ActionFilter::All, None, 200).unwrap())
            .await;
        done.reverse();
        done
    }

    fn take_judged(&self) -> Vec<(JobId, RuleId)> {
        std::mem::take(&mut *self.service.shared().seen.judged.lock().unwrap())
    }

    fn turns(&self) -> Vec<usize> {
        self.service.shared().seen.turns.lock().unwrap().clone()
    }
}

fn planned(rule: RuleId, job: u64, action: Action) -> Planned {
    Planned {
        rule,
        job: JobId(job),
        action,
    }
}

fn size(bytes: u64) -> Entry {
    Entry::Field(JobField::SizeBytes, Scalar::Uint(bytes))
}

fn text(field: JobField, value: &str) -> Entry {
    Entry::Field(field, Scalar::Text(value.into()))
}

fn fact(fact: JobFact, value: Scalar) -> Entry {
    Entry::Fact(fact, Observation::Known(value))
}
