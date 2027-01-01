// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the pass keeps in memory: what each job last looked like, which rules
// it matches, and what is still owed to it. It does no reading or writing of
// its own.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use weaver_rules::job::{Job, JobDecision, JobFact, JobHead, Unmeasured};
use weaver_rules::{Failure, Judged, Outcome, OutputProblem, OutputProblemKind};
use weaver_server_rules_store::{
    Candidate, CandidateState, JobId, Revision, RuleId, RuleMode, RuleRow,
};

use crate::facts::FactMask;
use crate::ruleset::{Held, RuleSet, engine_id};
use crate::writes::TurnWrites;

/// How many more jobs than were confirmed a rule must match to match too much.
const MASS_MATCH_JOBS: usize = 50;
/// Times in a row a rule may run out of time on a job before it is let be.
const TIME_LIMITS: u32 = 3;

/// The time a job must go on matching before it is acted on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wait {
    began_ms: i64,
    // As stored. It is reckoned anew when the rule's grace was changed.
    due_ms: i64,
}

impl Wait {
    fn begin(began_ms: i64, grace_ms: i64) -> Self {
        Self {
            began_ms,
            due_ms: began_ms.saturating_add(grace_ms),
        }
    }
}

/// How a match stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Match {
    Matched,
    Waiting(Wait),
    Acted,
}

impl Match {
    /// A match read of the database, of a rule with this grace. When it first
    /// matched may be long before it began to wait, in a dry run, so the
    /// beginning is reckoned from the end.
    pub(crate) fn of_stored(candidate: &Candidate, grace_ms: i64) -> Self {
        match (candidate.state, candidate.due_ms) {
            (CandidateState::Waiting, Some(due_ms)) => Self::Waiting(Wait {
                began_ms: due_ms.saturating_sub(grace_ms),
                due_ms,
            }),
            // The store takes no wait without an end.
            (CandidateState::Waiting, None) | (CandidateState::Matched, _) => Self::Matched,
            (CandidateState::Acted, _) => Self::Acted,
        }
    }

    fn stored(self) -> (CandidateState, Option<i64>) {
        match self {
            Self::Matched => (CandidateState::Matched, None),
            Self::Waiting(wait) => (CandidateState::Waiting, Some(wait.due_ms)),
            Self::Acted => (CandidateState::Acted, None),
        }
    }

    /// The match as the database holds it.
    pub(crate) fn candidate(
        self,
        (rule_id, revision): (RuleId, Revision),
        job_id: JobId,
        first_match_ms: i64,
    ) -> Candidate {
        let (state, due_ms) = self.stored();
        Candidate {
            rule_id,
            job_id,
            revision,
            state,
            first_match_ms,
            due_ms,
        }
    }

    fn wait(self) -> Option<Wait> {
        match self {
            Self::Waiting(wait) => Some(wait),
            Self::Matched | Self::Acted => None,
        }
    }
}

/// The jobs that match each rule.
#[derive(Default)]
pub(crate) struct Pairs(BTreeMap<RuleId, HashMap<JobId, Match>>);

impl Pairs {
    pub(crate) fn insert(&mut self, rule: RuleId, job: JobId, state: Match) {
        self.0.entry(rule).or_default().insert(job, state);
    }

    // The jobs that wait for a rule.
    fn waiting(&self, rule: RuleId) -> Vec<(JobId, Wait)> {
        self.0
            .get(&rule)
            .into_iter()
            .flatten()
            .filter_map(|(job, state)| Some((*job, state.wait()?)))
            .collect()
    }

    fn state(&self, rule: RuleId, job: JobId) -> Option<Match> {
        self.0.get(&rule)?.get(&job).copied()
    }

    pub(crate) fn count(&self, rule: RuleId) -> usize {
        self.0.get(&rule).map_or(0, HashMap::len)
    }

    fn remove(&mut self, rule: RuleId, job: JobId) {
        if let Some(jobs) = self.0.get_mut(&rule) {
            jobs.remove(&job);
        }
    }

    // Whether the job matched any rule.
    fn remove_job(&mut self, job: JobId) -> bool {
        let mut any = false;
        for jobs in self.0.values_mut() {
            any |= jobs.remove(&job).is_some();
        }
        any
    }

    fn is_empty(&self) -> bool {
        self.0.values().all(HashMap::is_empty)
    }
}

struct JobMemo {
    prints: Box<[u32]>,
    // The set of rules it was last judged under.
    judged_under: u64,
    // Which source has it.
    source: u32,
}

/// How a rule stands since its text or its mode was last set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Standing {
    pub(crate) revision: Revision,
    mode: RuleMode,
    pub(crate) matches: u32,
    pub(crate) held: BTreeMap<Unmeasured, u32>,
    pub(crate) failing: Option<(Failure<JobHead>, u32)>,
}

impl Standing {
    fn new(revision: Revision, mode: RuleMode) -> Self {
        Self {
            revision,
            mode,
            matches: 0,
            held: BTreeMap::new(),
            failing: None,
        }
    }

    // An outcome counts once for each reason it was held for.
    fn hold(&mut self, unknown: &[(JobFact, Unmeasured)]) {
        let reasons: BTreeSet<Unmeasured> = unknown.iter().map(|(_, reason)| *reason).collect();
        for reason in reasons {
            let count = self.held.entry(reason).or_default();
            *count = count.saturating_add(1);
        }
    }

    fn fail(&mut self, failure: Failure<JobHead>) {
        let count = self.failing.map_or(0, |(_, count)| count);
        self.failing = Some((failure, count.saturating_add(1)));
    }
}

/// A job judged in this turn.
pub(crate) struct JudgedJob {
    pub(crate) id: JobId,
    pub(crate) source: u32,
    pub(crate) prints: Vec<u32>,
    pub(crate) judged: Vec<Judged<Job>>,
}

/// A job to act on, and the rules that decided so, by position.
pub(crate) struct Act {
    pub(crate) job: JobId,
    pub(crate) decided: Vec<((RuleId, Revision), JobDecision)>,
}

// The jobs a rule had no action left for.
#[derive(Default)]
struct Capped {
    jobs: BTreeSet<JobId>,
    // Those of them that are not among the rule's matches. A job's match does
    // not change while it is here: what changes one takes the job out first.
    unrecorded: BTreeSet<JobId>,
}

#[derive(Default)]
pub(crate) struct Ledger {
    jobs: HashMap<JobId, JobMemo>,
    pairs: Pairs,
    // Every rule there is, disabled ones too.
    standing: BTreeMap<RuleId, Standing>,
    // How many matches of a rule were confirmed, or were there at the start.
    baselines: BTreeMap<RuleId, usize>,
    capped: BTreeMap<RuleId, Capped>,
    // The waits still to end, the next one first, each of a job that was
    // judged. One goes in as its job is judged and out as it is judged again,
    // is let be or the rules change, so there are never more than matches.
    waits: BTreeSet<(i64, RuleId, JobId)>,
    // How often in a row a rule ran out of time on a job.
    slow: BTreeMap<(JobId, RuleId), u32>,
    // Jobs no source gave when all were asked for.
    missing: BTreeSet<JobId>,
    // Jobs to look at since the hour changed.
    hourly: BTreeSet<JobId>,
}

// What a decision on a job comes to.
enum Step {
    Nothing,
    Record(Match),
    Act,
}

fn on_decided(rule: &Held, held: Option<Match>, now_ms: i64) -> Step {
    match (held, rule.mode) {
        (None | Some(Match::Waiting(_)), RuleMode::DryRun) => Step::Record(Match::Matched),
        // What a dry run matched is acted on once the rule is enabled, and its
        // wait begins then.
        (None | Some(Match::Matched), RuleMode::Enabled) => {
            if rule.grace_ms > 0 {
                Step::Record(Match::Waiting(Wait::begin(now_ms, rule.grace_ms)))
            } else {
                Step::Act
            }
        }
        (Some(Match::Waiting(wait)), RuleMode::Enabled) => {
            let now = Wait::begin(wait.began_ms, rule.grace_ms);
            if now.due_ms <= now_ms {
                Step::Act
            } else if now == wait {
                Step::Nothing
            } else {
                Step::Record(Match::Waiting(now))
            }
        }
        // A match is acted on once.
        (Some(Match::Acted), RuleMode::Enabled)
        | (Some(Match::Matched | Match::Acted), RuleMode::DryRun)
        | (None | Some(Match::Matched | Match::Waiting(_) | Match::Acted), RuleMode::Disabled) => {
            Step::Nothing
        }
    }
}

// Whether a rule matches far more of the `total` jobs than the operator saw.
pub(crate) fn too_much(matches: usize, baseline: usize, total: usize) -> bool {
    matches >= baseline.saturating_add(MASS_MATCH_JOBS)
        && matches.saturating_mul(4) > baseline.saturating_mul(5)
        && matches.saturating_mul(4) > total
}

// The record of actions takes no text with a NUL byte, so neither does a job.
fn unrecordable(decision: &JobDecision) -> Option<Failure<JobHead>> {
    let nul = |text: &str| text.contains('\0');
    let head = if decision.add_tags.iter().any(|tag| nul(tag)) {
        JobHead::AddTags
    } else if decision.remove_tags.iter().any(|tag| nul(tag)) {
        JobHead::RemoveTags
    } else if decision.run_script.as_deref().is_some_and(nul) {
        JobHead::RunScript
    } else {
        return None;
    };
    Some(Failure::Output(OutputProblem {
        head,
        kind: OutputProblemKind::Refused,
    }))
}

fn anew(rows: &[RuleRow]) -> BTreeMap<RuleId, Standing> {
    rows.iter()
        .map(|row| (row.id, Standing::new(row.revision, row.mode)))
        .collect()
}

impl Ledger {
    /// Starts from the matches read of `rows`.
    pub(crate) fn new(pairs: Pairs, rows: &[RuleRow]) -> Self {
        Self {
            baselines: rows
                .iter()
                .map(|row| (row.id, pairs.count(row.id)))
                .collect(),
            pairs,
            standing: anew(rows),
            ..Self::default()
        }
    }

    /// Takes up the rules as they are now. The matches of a rule that was
    /// saved or deleted went with its old text; what was owed is owed anew,
    /// for every job is judged again. `confirmed` is how many matches each
    /// rule was confirmed with since the last time.
    ///
    /// The waits of a rule that was not enabled all along went as well. They
    /// go from the database with `writes`, for one may have been written after
    /// the change dropped them.
    pub(crate) fn take_rules(
        &mut self,
        rows: &[RuleRow],
        confirmed: BTreeMap<RuleId, usize>,
        writes: &mut TurnWrites,
    ) {
        let mut before = std::mem::replace(&mut self.standing, anew(rows));
        for (rule, now) in &mut self.standing {
            if let Some(before) = before.get_mut(rule)
                && (before.revision, before.mode) == (now.revision, now.mode)
            {
                now.held = std::mem::take(&mut before.held);
                now.failing = before.failing;
            }
        }
        let stayed_enabled: BTreeSet<RuleId> = self
            .standing
            .iter()
            .filter(|(rule, now)| {
                now.mode == RuleMode::Enabled
                    && before
                        .get(rule)
                        .is_some_and(|before| before.mode == RuleMode::Enabled)
                    // It may have been a dry run in between.
                    && !confirmed.contains_key(rule)
            })
            .map(|(rule, _)| *rule)
            .collect();
        self.baselines.extend(confirmed);
        let standing = &self.standing;
        self.baselines.retain(|rule, _| standing.contains_key(rule));
        self.pairs
            .0
            .retain(|rule, _| match (before.get(rule), standing.get(rule)) {
                (Some(before), Some(now)) => before.revision == now.revision,
                (None, _) | (_, None) => false,
            });
        for rule in standing.keys() {
            if stayed_enabled.contains(rule) {
                continue;
            }
            for (job, _) in self.pairs.waiting(*rule) {
                self.pairs.remove(*rule, job);
                writes.ended.entry(*rule).or_default().push(job);
            }
        }
        self.capped.clear();
        self.waits.clear();
        self.slow.clear();
        self.missing.clear();
        self.hourly.clear();
    }

    /// The hour changed: every job is to be looked at, for its hours may have
    /// though it is still. Its prints tell which rules it concerns.
    pub(crate) fn note_hour(&mut self) {
        self.hourly = self.jobs.keys().copied().collect();
    }

    /// Takes out at most `limit` jobs not looked at since the hour changed,
    /// each with its source.
    pub(crate) fn take_hourly(&mut self, limit: usize) -> BTreeMap<JobId, u32> {
        let mut taken = BTreeMap::new();
        while taken.len() < limit
            && let Some(job) = self.hourly.pop_first()
        {
            if let Some(memo) = self.jobs.get(&job) {
                taken.insert(job, memo.source);
            }
        }
        taken
    }

    /// How each rule stands, its matches counted now.
    pub(crate) fn standing(&self) -> BTreeMap<RuleId, Standing> {
        self.standing
            .iter()
            .map(|(rule, standing)| {
                let matches = u32::try_from(self.pairs.count(*rule)).unwrap_or(u32::MAX);
                (
                    *rule,
                    Standing {
                        matches,
                        ..standing.clone()
                    },
                )
            })
            .collect()
    }

    /// Whether no job matches any rule.
    pub(crate) fn no_matches(&self) -> bool {
        self.pairs.is_empty()
    }

    /// When the next wait ends.
    pub(crate) fn next_due(&self) -> Option<i64> {
        self.waits.first().map(|(due_ms, _, _)| *due_ms)
    }

    /// Whether a job must be looked at though it did not change.
    pub(crate) fn owes(&self, now_ms: i64) -> bool {
        !self.capped.is_empty()
            || !self.slow.is_empty()
            || !self.missing.is_empty()
            || !self.hourly.is_empty()
            || self.next_due().is_some_and(|due_ms| due_ms <= now_ms)
    }

    /// At most `limit` jobs to judge again though they did not change, each
    /// with its source. A rule with a cap gets no more than it can act on.
    pub(crate) fn owed(&self, set: &RuleSet, limit: usize, now_ms: i64) -> BTreeMap<JobId, u32> {
        let slow = self.slow.keys().map(|(job, _)| *job);
        let capped = set.rules.iter().flat_map(|rule| {
            let cap = action_cap(rule);
            self.capped
                .get(&rule.id)
                .into_iter()
                .flat_map(move |capped| capped.jobs.iter().take(cap).copied())
        });
        let waited = self
            .waits
            .iter()
            .take_while(|(due_ms, _, _)| *due_ms <= now_ms)
            .map(|(_, _, job)| *job);
        let mut owed = BTreeMap::new();
        for job in slow.chain(capped).chain(waited) {
            if owed.len() == limit {
                break;
            }
            // What is owed was judged, so the job is known.
            if let Some(memo) = self.jobs.get(&job) {
                owed.insert(job, memo.source);
            }
        }
        owed
    }

    /// Takes out at most `limit` jobs no source gave.
    pub(crate) fn take_missing(&mut self, limit: usize) -> Vec<JobId> {
        let mut taken = Vec::new();
        while taken.len() < limit
            && let Some(job) = self.missing.pop_first()
        {
            taken.push(job);
        }
        taken
    }

    /// The rules to judge a job by: all of them when it is new or the rules
    /// are, else those that read an entry that moved and those that owe it.
    pub(crate) fn select(
        &self,
        set: &RuleSet,
        job: JobId,
        prints: &[u32],
        now_ms: i64,
    ) -> Vec<weaver_rules::RuleId> {
        let moved = match self.jobs.get(&job) {
            Some(memo) if memo.judged_under == set.revision => {
                Some(FactMask::moved(&memo.prints, prints))
            }
            Some(_) | None => None,
        };
        let mut rules: Vec<_> = set
            .rules
            .iter()
            .filter(|rule| {
                moved.is_none_or(|moved| !(moved & rule.mask).is_empty())
                    || self.slow.contains_key(&(job, rule.id))
                    || self
                        .capped
                        .get(&rule.id)
                        .is_some_and(|capped| capped.jobs.contains(&job))
                    || self.wait_ended(rule.id, job, now_ms)
            })
            .map(|rule| engine_id(rule.id))
            .collect();
        rules.sort_unstable();
        rules
    }

    // Whether a job's wait is over and the job was not judged since.
    fn wait_ended(&self, rule: RuleId, job: JobId, now_ms: i64) -> bool {
        self.pairs
            .state(rule, job)
            .and_then(Match::wait)
            .is_some_and(|wait| {
                wait.due_ms <= now_ms && self.waits.contains(&(wait.due_ms, rule, job))
            })
    }

    fn uncap(&mut self, rule: RuleId, job: JobId) {
        if let Some(capped) = self.capped.get_mut(&rule) {
            capped.jobs.remove(&job);
            capped.unrecorded.remove(&job);
            if capped.jobs.is_empty() {
                self.capped.remove(&rule);
            }
        }
    }

    /// Drops what is known of a job. Whether it matched any rule.
    pub(crate) fn forget(&mut self, job: JobId) -> bool {
        self.jobs.remove(&job);
        self.missing.remove(&job);
        self.hourly.remove(&job);
        self.let_be(job);
        self.pairs.remove_job(job)
    }

    /// Owes a job nothing more: its source has it no longer.
    pub(crate) fn let_be(&mut self, job: JobId) {
        let rules: Vec<RuleId> = self.standing.keys().copied().collect();
        for rule in rules {
            self.uncap(rule, job);
            if let Some(wait) = self.pairs.state(rule, job).and_then(Match::wait) {
                self.waits.remove(&(wait.due_ms, rule, job));
            }
        }
        let of_job = (job, RuleId(0))..=(job, RuleId(u32::MAX));
        while let Some((&slow, _)) = self.slow.range(of_job.clone()).next() {
            self.slow.remove(&slow);
        }
    }

    /// Every source gave all its jobs: the others may be gone.
    pub(crate) fn note_missing(&mut self, set: &RuleSet) {
        let unseen = self
            .jobs
            .iter()
            .filter(|(_, memo)| memo.judged_under != set.revision)
            .map(|(job, _)| *job);
        let unknown = self
            .pairs
            .0
            .values()
            .flat_map(HashMap::keys)
            .filter(|job| !self.jobs.contains_key(job))
            .copied();
        self.missing = unseen.chain(unknown).collect();
    }

    /// Takes up what came of a turn's jobs. What it changes goes to `writes`;
    /// what is to be applied is returned, not yet noted as done. `total` is
    /// how many jobs there are.
    pub(crate) fn settle(
        &mut self,
        set: &mut RuleSet,
        jobs: Vec<JudgedJob>,
        total: usize,
        now_ms: i64,
        writes: &mut TurnWrites,
    ) -> Vec<Act> {
        let by_id: HashMap<_, usize> = set
            .rules
            .iter()
            .enumerate()
            .map(|(at, rule)| (engine_id(rule.id), at))
            .collect();
        // What enabled rules newly decided, by the rule's place in the set.
        let mut decided: Vec<Vec<(JobId, JobDecision)>> = Vec::new();
        decided.resize_with(set.rules.len(), Vec::new);

        for job in jobs {
            for judged in job.judged {
                let Some(&at) = by_id.get(&judged.rule) else {
                    continue;
                };
                let rule = &set.rules[at];
                if let Some(decision) =
                    self.take_outcome(rule, job.id, judged.outcome, now_ms, writes)
                {
                    decided[at].push((job.id, decision));
                }
            }
            self.jobs.insert(
                job.id,
                JobMemo {
                    prints: job.prints.into_boxed_slice(),
                    judged_under: set.revision,
                    source: job.source,
                },
            );
        }

        let mut acts: BTreeMap<JobId, Act> = BTreeMap::new();
        for (rule, decided) in set.rules.iter_mut().zip(decided) {
            match rule.mode {
                RuleMode::Disabled | RuleMode::DryRun => continue,
                RuleMode::Enabled => {}
            }
            // Some are matches already, from a dry run or a wait. No job that
            // was decided on is still among those past the cap.
            let new = |job: JobId| self.pairs.state(rule.id, job).is_none();
            let matches = self.pairs.count(rule.id)
                + decided.iter().filter(|(job, _)| new(*job)).count()
                + self
                    .capped
                    .get(&rule.id)
                    .map_or(0, |capped| capped.unrecorded.len());
            let baseline = self.baselines.get(&rule.id).copied().unwrap_or(0);
            if too_much(matches, baseline, total) {
                rule.mode = RuleMode::DryRun;
                self.standing
                    .insert(rule.id, Standing::new(rule.revision, rule.mode));
                writes.mass_matched.insert(rule.id, rule.revision);
                // Its waits go with the mode, the matches stay.
                for (job, wait) in self.pairs.waiting(rule.id) {
                    self.waits.remove(&(wait.due_ms, rule.id, job));
                    self.note(
                        (rule.id, rule.revision),
                        job,
                        Match::Matched,
                        wait.began_ms,
                        writes,
                    );
                }
                for (job, _) in decided {
                    if self.pairs.state(rule.id, job).is_some() {
                        continue;
                    }
                    self.note(
                        (rule.id, rule.revision),
                        job,
                        Match::Matched,
                        now_ms,
                        writes,
                    );
                }
                continue;
            }
            let cap = action_cap(rule);
            for (nth, (job, decision)) in decided.into_iter().enumerate() {
                if nth < cap {
                    acts.entry(job)
                        .or_insert_with(|| Act {
                            job,
                            decided: Vec::new(),
                        })
                        .decided
                        .push(((rule.id, rule.revision), decision));
                } else {
                    let recorded = self.pairs.state(rule.id, job).is_some();
                    let capped = self.capped.entry(rule.id).or_default();
                    capped.jobs.insert(job);
                    if !recorded {
                        capped.unrecorded.insert(job);
                    }
                }
            }
        }
        acts.into_values().collect()
    }

    // The decision, when it is to be acted on. A wait that is over is owed no
    // more once its job is judged, whatever came of it: one the rule could not
    // decide on is judged again when the job changes.
    fn take_outcome(
        &mut self,
        rule: &Held,
        job: JobId,
        outcome: Outcome<Job>,
        now_ms: i64,
        writes: &mut TurnWrites,
    ) -> Option<JobDecision> {
        if let Some(wait) = self.pairs.state(rule.id, job).and_then(Match::wait) {
            self.waits.remove(&(wait.due_ms, rule.id, job));
        }
        let decision = self.judge_outcome(rule, job, outcome, now_ms, writes);
        if let Some(wait) = self.pairs.state(rule.id, job).and_then(Match::wait)
            && wait.due_ms > now_ms
        {
            self.waits.insert((wait.due_ms, rule.id, job));
        }
        decision
    }

    fn judge_outcome(
        &mut self,
        rule: &Held,
        job: JobId,
        outcome: Outcome<Job>,
        now_ms: i64,
        writes: &mut TurnWrites,
    ) -> Option<JobDecision> {
        self.uncap(rule.id, job);
        let slow = self.slow.remove(&(job, rule.id)).unwrap_or(0);
        let held = self.pairs.state(rule.id, job);
        match outcome {
            Outcome::NoMatch => {
                if held.is_some() {
                    self.pairs.remove(rule.id, job);
                    writes.ended.entry(rule.id).or_default().push(job);
                }
            }
            Outcome::Decided(decision) => {
                if let Some(failure) = unrecordable(&decision) {
                    self.fail(rule.id, failure);
                    return None;
                }
                match on_decided(rule, held, now_ms) {
                    Step::Nothing => {}
                    Step::Record(state) => {
                        self.note((rule.id, rule.revision), job, state, now_ms, writes);
                    }
                    Step::Act => return Some(decision),
                }
            }
            Outcome::Held(unknown) => {
                if let Some(standing) = self.standing.get_mut(&rule.id) {
                    standing.hold(&unknown);
                }
            }
            // A thread that was held up looks the same as a rule that is slow,
            // so once is not taken for an answer.
            Outcome::Failed(Failure::TimeLimit) if slow + 1 < TIME_LIMITS => {
                self.slow.insert((job, rule.id), slow + 1);
            }
            Outcome::Failed(failure) => self.fail(rule.id, failure),
        }
        None
    }

    fn fail(&mut self, rule: RuleId, failure: Failure<JobHead>) {
        if let Some(standing) = self.standing.get_mut(&rule) {
            standing.fail(failure);
        }
    }

    /// Notes that a job matches a rule, here and in `writes`. The database
    /// keeps the time of a match it has.
    pub(crate) fn note(
        &mut self,
        (rule, revision): (RuleId, Revision),
        job: JobId,
        state: Match,
        first_match_ms: i64,
        writes: &mut TurnWrites,
    ) {
        self.pairs.insert(rule, job, state);
        writes
            .matches
            .push(state.candidate((rule, revision), job, first_match_ms));
    }
}

// The jobs a rule may act on in one turn. One stored with none would owe its
// jobs for ever, so it gets one.
fn action_cap(rule: &Held) -> usize {
    rule.max_actions_per_run.max(1) as usize
}
