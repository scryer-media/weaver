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

/// The jobs that match each rule.
#[derive(Default)]
pub(crate) struct Pairs(BTreeMap<RuleId, HashMap<JobId, CandidateState>>);

impl Pairs {
    pub(crate) fn insert(&mut self, rule: RuleId, job: JobId, state: CandidateState) {
        self.0.entry(rule).or_default().insert(job, state);
    }

    fn state(&self, rule: RuleId, job: JobId) -> Option<CandidateState> {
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

#[derive(Default)]
pub(crate) struct Ledger {
    jobs: HashMap<JobId, JobMemo>,
    pairs: Pairs,
    // Every rule there is, disabled ones too.
    standing: BTreeMap<RuleId, Standing>,
    // How many matches of a rule were confirmed, or were there at the start.
    baselines: BTreeMap<RuleId, usize>,
    // Jobs a rule had no action left for.
    capped: BTreeMap<RuleId, BTreeSet<JobId>>,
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
    Record,
    Act,
}

fn on_decided(mode: RuleMode, held: Option<CandidateState>) -> Step {
    match (held, mode) {
        (None, RuleMode::DryRun) => Step::Record,
        // What a dry run matched is acted on once the rule is enabled.
        (None | Some(CandidateState::Matched | CandidateState::Waiting), RuleMode::Enabled) => {
            Step::Act
        }
        // A match is acted on once.
        (Some(CandidateState::Acted), RuleMode::Enabled)
        | (
            Some(CandidateState::Matched | CandidateState::Waiting | CandidateState::Acted),
            RuleMode::DryRun,
        )
        | (
            None | Some(CandidateState::Matched | CandidateState::Waiting | CandidateState::Acted),
            RuleMode::Disabled,
        ) => Step::Nothing,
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
    pub(crate) fn take_rules(&mut self, rows: &[RuleRow], confirmed: BTreeMap<RuleId, usize>) {
        let mut before = std::mem::replace(&mut self.standing, anew(rows));
        for (rule, now) in &mut self.standing {
            if let Some(before) = before.get_mut(rule)
                && (before.revision, before.mode) == (now.revision, now.mode)
            {
                now.held = std::mem::take(&mut before.held);
                now.failing = before.failing;
            }
        }
        self.baselines.extend(confirmed);
        let standing = &self.standing;
        self.baselines.retain(|rule, _| standing.contains_key(rule));
        self.pairs
            .0
            .retain(|rule, _| match (before.get(rule), standing.get(rule)) {
                (Some(before), Some(now)) => before.revision == now.revision,
                (None, _) | (_, None) => false,
            });
        self.capped.clear();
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

    /// Whether a job must be looked at though it did not change.
    pub(crate) fn owes(&self) -> bool {
        !self.capped.is_empty()
            || !self.slow.is_empty()
            || !self.missing.is_empty()
            || !self.hourly.is_empty()
    }

    /// At most `limit` jobs to judge again though they did not change, each
    /// with its source. A rule with a cap gets no more than it can act on.
    pub(crate) fn owed(&self, set: &RuleSet, limit: usize) -> BTreeMap<JobId, u32> {
        let slow = self.slow.keys().map(|(job, _)| *job);
        let capped = set.rules.iter().flat_map(|rule| {
            let cap = action_cap(rule);
            self.capped
                .get(&rule.id)
                .into_iter()
                .flat_map(move |jobs| jobs.iter().take(cap).copied())
        });
        let mut owed = BTreeMap::new();
        for job in slow.chain(capped) {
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
                        .is_some_and(|jobs| jobs.contains(&job))
            })
            .map(|rule| engine_id(rule.id))
            .collect();
        rules.sort_unstable();
        rules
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
        self.capped.retain(|_, jobs| {
            jobs.remove(&job);
            !jobs.is_empty()
        });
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
            // Some are matches already, from a dry run.
            let new = |job: JobId| self.pairs.state(rule.id, job).is_none();
            let matches =
                self.pairs.count(rule.id) + decided.iter().filter(|(job, _)| new(*job)).count();
            let baseline = self.baselines.get(&rule.id).copied().unwrap_or(0);
            if too_much(matches, baseline, total) {
                rule.mode = RuleMode::DryRun;
                self.standing
                    .insert(rule.id, Standing::new(rule.revision, rule.mode));
                writes.mass_matched.insert(rule.id, rule.revision);
                for (job, _) in decided {
                    if self.pairs.state(rule.id, job).is_some() {
                        continue;
                    }
                    self.note(
                        (rule.id, rule.revision),
                        job,
                        CandidateState::Matched,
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
                    self.capped.entry(rule.id).or_default().insert(job);
                }
            }
        }
        acts.into_values().collect()
    }

    // The decision, when it is to be acted on.
    fn take_outcome(
        &mut self,
        rule: &Held,
        job: JobId,
        outcome: Outcome<Job>,
        now_ms: i64,
        writes: &mut TurnWrites,
    ) -> Option<JobDecision> {
        if let Some(jobs) = self.capped.get_mut(&rule.id) {
            jobs.remove(&job);
            if jobs.is_empty() {
                self.capped.remove(&rule.id);
            }
        }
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
                match on_decided(rule.mode, held) {
                    Step::Nothing => {}
                    Step::Record => {
                        self.note(
                            (rule.id, rule.revision),
                            job,
                            CandidateState::Matched,
                            now_ms,
                            writes,
                        );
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

    /// Notes that a job matches a rule, here and in `writes`.
    pub(crate) fn note(
        &mut self,
        (rule, revision): (RuleId, Revision),
        job: JobId,
        state: CandidateState,
        now_ms: i64,
        writes: &mut TurnWrites,
    ) {
        self.pairs.insert(rule, job, state);
        writes.matches.push(Candidate {
            rule_id: rule,
            job_id: job,
            revision,
            state,
            first_match_ms: now_ms,
            due_ms: None,
        });
    }
}

// The jobs a rule may act on in one turn. One stored with none would owe its
// jobs for ever, so it gets one.
fn action_cap(rule: &Held) -> usize {
    rule.max_actions_per_run.max(1) as usize
}
