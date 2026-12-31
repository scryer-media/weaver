// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rules service as the rest of the server calls it. No call waits for a
// pass over the jobs: each reads the database and what the pass last left on
// the board, or changes the rules and rings.

use std::collections::BTreeMap;
use std::io;
use std::num::NonZeroU32;
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};
use weaver_rules::builder::{self, DecodeError, EncodeError, Model, Problems, Schema};
use weaver_rules::job::{Job, JobHead, Template, Unmeasured};
use weaver_rules::{Checked, Diagnostic, Failure, Family, Limits, Refused};
use weaver_server_db::persistence::connection::Database;
use weaver_server_rules_store::{
    Action, ActionFilter, ActionId, Candidate, Confirmed, JobId, MAX_PAGE, PRUNE_BATCH, Revision,
    RuleFamily, RuleId, RuleMode, RuleRow, RulesStore, RulesStoreError,
};

use crate::facts::FactMask;
use crate::judge::{Judge, JudgeStopped, NewSource, Prepared, Rejected, TryOutcome};
use crate::ledger::Standing;
use crate::pass::Pass;
use crate::ports::{Clock, JobActions, JobSource};
use crate::ruleset::{engine_id, engine_revision};

/// A handle on the database the rules are in.
pub trait RulesDatabase: Deref<Target = Database> + Clone + Send + Sync + 'static {}

impl<D: Deref<Target = Database> + Clone + Send + Sync + 'static> RulesDatabase for D {}

#[derive(Debug, thiserror::Error)]
pub enum RulesError {
    #[error(transparent)]
    Store(#[from] RulesStoreError),
    #[error("the rule was refused")]
    Refused(Vec<Diagnostic>),
    #[error("the form cannot be written as a rule")]
    Form(Problems),
    #[error(transparent)]
    FormTooLarge(EncodeError),
    #[error("the rule is at revision {}, not {}", .found.0, .given.0)]
    RevisionMoved { given: Revision, found: Revision },
    #[error("{found} jobs match the rule, not {given}")]
    MatchesMoved { given: u32, found: u32 },
    #[error("the thread that judges rules did not start")]
    JudgeNotStarted(#[source] io::Error),
    #[error(transparent)]
    JudgeStopped(#[from] JudgeStopped),
    #[error("a call to the database did not finish")]
    Unfinished(#[from] JoinError),
}

impl From<Rejected> for RulesError {
    fn from(rejected: Rejected) -> Self {
        match rejected {
            Rejected::Rego(diagnostics) => Self::Refused(diagnostics),
            Rejected::Form(problems) => Self::Form(problems),
            Rejected::FormTooLarge(error) => Self::FormTooLarge(error),
        }
    }
}

/// How much a rule may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleLimits {
    /// The jobs it may act on in one turn.
    pub max_actions_per_run: NonZeroU32,
    pub grace_seconds: u32,
}

/// Whether a rule works.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Health {
    Healthy,
    /// It did not pass its check and judges nothing.
    Refused(Vec<Diagnostic>),
    /// Its last failure, and how many there were since its text or its mode
    /// was last set.
    Failing {
        failure: Failure<JobHead>,
        count: u32,
    },
}

/// A rule as listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleView {
    pub row: RuleRow,
    pub matches: u32,
    pub last_action_ms: Option<i64>,
    pub health: Health,
    /// How often it was held since its text or its mode was last set, by reason.
    pub held: Vec<(Unmeasured, u32)>,
}

/// The form a rule was made with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredForm {
    /// It was written as text.
    None,
    Model(Model<Job>),
    Unreadable(DecodeError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleDetail {
    pub row: RuleRow,
    pub rego: String,
    pub form: StoredForm,
}

/// What enabling a rule would be about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnableCounts {
    pub revision: Revision,
    pub matches: u32,
    /// Of those, the private ones.
    pub private: u32,
    /// Of those, the ones known to be short of their seeding goal.
    pub short_of_goal: u32,
}

/// What the pass shows of the rules.
#[derive(Default)]
pub(crate) struct Board {
    refused: BTreeMap<RuleId, Refused>,
    standing: BTreeMap<RuleId, Standing>,
}

impl Board {
    pub(crate) fn load(&mut self, refused: Vec<Refused>, standing: BTreeMap<RuleId, Standing>) {
        self.refused = refused
            .into_iter()
            .map(|refused| (RuleId(refused.id.0), refused))
            .collect();
        self.standing = standing;
    }

    pub(crate) fn stand(&mut self, standing: BTreeMap<RuleId, Standing>) {
        self.standing = standing;
    }

    // What the board has of an older revision says nothing of this one.
    fn view(&self, row: RuleRow, last_action_ms: Option<i64>) -> RuleView {
        let refused = self
            .refused
            .get(&row.id)
            .filter(|refused| refused.revision == engine_revision(row.revision));
        let standing = self
            .standing
            .get(&row.id)
            .filter(|standing| standing.revision == row.revision);
        let failing = standing.and_then(|standing| standing.failing);
        let health = match (refused, failing) {
            (Some(refused), _) => Health::Refused(refused.diagnostics.clone()),
            (None, Some((failure, count))) => Health::Failing { failure, count },
            (None, None) => Health::Healthy,
        };
        RuleView {
            matches: standing.map_or(0, |standing| standing.matches),
            held: standing
                .map(|standing| {
                    standing
                        .held
                        .iter()
                        .map(|(reason, count)| (*reason, *count))
                        .collect()
                })
                .unwrap_or_default(),
            row,
            last_action_ms,
            health,
        }
    }
}

/// What the pass and the operations both use.
pub(crate) struct Shared<S, A, C, D> {
    pub(crate) sources: Vec<S>,
    pub(crate) actions: A,
    pub(crate) clock: C,
    pub(crate) store: RulesStore<D>,
    pub(crate) judge: Judge,
    pub(crate) rules_changed: Arc<watch::Sender<u64>>,
    /// Held by whoever changes a rule, for the length of the change.
    pub(crate) changes: Arc<tokio::sync::Mutex<()>>,
    board: Mutex<Board>,
    // The matches a rule was confirmed with, until the pass takes them up.
    confirmed: Arc<Mutex<BTreeMap<RuleId, usize>>>,
    #[cfg(test)]
    pub(crate) seen: crate::tests::Seen,
}

impl<S, A, C, D> Shared<S, A, C, D> {
    pub(crate) fn board(&self) -> MutexGuard<'_, Board> {
        self.board.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn confirmed(&self) -> MutexGuard<'_, BTreeMap<RuleId, usize>> {
        self.confirmed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Runs a call that blocks on the database off the async runtime.
pub(crate) async fn blocking<T: Send + 'static>(
    call: impl FnOnce() -> T + Send + 'static,
) -> Result<T, JoinError> {
    tokio::task::spawn_blocking(call).await
}

/// Judges jobs by the operator's rules. The pass ends with the service.
pub struct RulesService<S, A, C, D> {
    shared: Arc<Shared<S, A, C, D>>,
    stop: watch::Sender<bool>,
    pass: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl<S, A, C, D> RulesService<S, A, C, D>
where
    S: JobSource,
    A: JobActions,
    C: Clock,
    D: RulesDatabase,
{
    /// Starts the judge thread and the pass, on the runtime of the caller.
    pub fn start(
        sources: Vec<S>,
        actions: A,
        clock: C,
        store: RulesStore<D>,
    ) -> Result<Self, RulesError> {
        Self::start_with(sources, actions, clock, store, Job::limits())
    }

    pub(crate) fn start_with(
        sources: Vec<S>,
        actions: A,
        clock: C,
        store: RulesStore<D>,
        limits: Limits,
    ) -> Result<Self, RulesError> {
        let shared = Arc::new(Shared {
            sources,
            actions,
            clock,
            store,
            judge: Judge::start(limits).map_err(RulesError::JudgeNotStarted)?,
            rules_changed: Arc::new(watch::channel(0).0),
            changes: Arc::default(),
            board: Mutex::default(),
            confirmed: Arc::default(),
            #[cfg(test)]
            seen: crate::tests::Seen::default(),
        });
        let (stop, stopped) = watch::channel(false);
        let pass = tokio::spawn(Pass::new(Arc::clone(&shared), stopped).run());
        Ok(Self {
            shared,
            stop,
            pass: tokio::sync::Mutex::new(Some(pass)),
        })
    }

    /// Stops the pass and waits until what it was doing is written.
    pub async fn shutdown(&self) -> Result<(), RulesError> {
        self.stop.send_replace(true);
        match self.pass.lock().await.take() {
            Some(pass) => Ok(pass.await?),
            None => Ok(()),
        }
    }

    // A call that only reads, or that changes no rule.
    async fn read<T: Send + 'static>(
        &self,
        call: impl FnOnce(&RulesStore<D>) -> Result<T, RulesError> + Send + 'static,
    ) -> Result<T, RulesError> {
        let store = self.shared.store.clone();
        blocking(move || call(&store)).await?
    }

    // A change of the rules, one at a time. It rings from where it is made, so
    // the pass learns of it even when the caller goes away.
    async fn change<T: Send + 'static>(
        &self,
        call: impl FnOnce(&RulesStore<D>, i64) -> Result<T, RulesError> + Send + 'static,
    ) -> Result<T, RulesError> {
        let changes = Arc::clone(&self.shared.changes).lock_owned().await;
        let store = self.shared.store.clone();
        let ring = Arc::clone(&self.shared.rules_changed);
        let now_ms = self.shared.clock.now_ms();
        blocking(move || {
            let _changes = changes;
            let changed = call(&store, now_ms);
            if changed.is_ok() {
                ring.send_modify(|count| *count += 1);
            }
            changed
        })
        .await?
    }

    pub async fn list(&self) -> Result<Vec<RuleView>, RulesError> {
        let (rows, times) = self
            .read(|store| Ok((store.rules()?, store.last_action_times()?)))
            .await?;
        let times: BTreeMap<RuleId, i64> = times.into_iter().collect();
        let board = self.shared.board();
        Ok(rows
            .into_iter()
            .map(|row| {
                let last = times.get(&row.id).copied();
                board.view(row, last)
            })
            .collect())
    }

    pub async fn get(&self, id: RuleId) -> Result<RuleDetail, RulesError> {
        self.read(move |store| {
            let row = store.rule(id)?;
            let source = store.source(id, row.revision)?;
            let form = match source.builder_model.as_deref().map(builder::decode::<Job>) {
                None => StoredForm::None,
                Some(Ok(model)) => StoredForm::Model(model),
                Some(Err(error)) => StoredForm::Unreadable(error),
            };
            Ok(RuleDetail {
                row,
                rego: source.rego,
                form,
            })
        })
        .await
    }

    /// What a form for a rule offers.
    pub fn schema(&self) -> Schema<Job> {
        builder::schema::<Job>()
    }

    /// The rules offered to start from.
    pub fn templates(&self) -> &'static [Template] {
        weaver_rules::job::templates()
    }

    /// Checks a text as a new rule. The inner result is the check's.
    pub async fn check_rego(
        &self,
        text: String,
    ) -> Result<Result<Checked<Job>, Vec<Diagnostic>>, RulesError> {
        match self.prepare(None, NewSource::Rego(text)).await {
            Ok(prepared) => Ok(Ok(prepared.checked)),
            Err(RulesError::Refused(diagnostics)) => Ok(Err(diagnostics)),
            Err(error) => Err(error),
        }
    }

    /// Writes a form as the text of a rule. The inner result is the form's.
    pub async fn check_model(
        &self,
        model: Model<Job>,
    ) -> Result<Result<String, Problems>, RulesError> {
        match self.shared.judge.write(model).await? {
            Ok(rego) => Ok(Ok(rego)),
            Err(Rejected::Form(problems)) => Ok(Err(problems)),
            Err(error @ (Rejected::Rego(_) | Rejected::FormTooLarge(_))) => Err(error.into()),
        }
    }

    async fn prepare(&self, id: Option<RuleId>, source: NewSource) -> Result<Prepared, RulesError> {
        Ok(self
            .shared
            .judge
            .prepare(id.map(engine_id), source)
            .await??)
    }

    /// Stores a new rule that passes its check, last and in a dry run.
    pub async fn create(
        &self,
        name: String,
        source: NewSource,
        limits: RuleLimits,
    ) -> Result<RuleRow, RulesError> {
        let prepared = self.prepare(None, source).await?;
        self.change(move |store, now_ms| {
            Ok(store.create_rule(
                &name,
                RuleFamily::Job,
                prepared.rego,
                prepared.checked.hash.0,
                prepared.model,
                limits.max_actions_per_run.get(),
                limits.grace_seconds,
                now_ms,
            )?)
        })
        .await
    }

    /// Stores a new text of the rule still at `expected`, if it passes its
    /// check. An enabled rule goes back to a dry run.
    pub async fn save(
        &self,
        id: RuleId,
        expected: Revision,
        source: NewSource,
    ) -> Result<RuleRow, RulesError> {
        let prepared = self.prepare(Some(id), source).await?;
        self.change(move |store, now_ms| {
            Ok(store.save_revision(
                id,
                expected,
                prepared.rego,
                prepared.checked.hash.0,
                prepared.model,
                true,
                now_ms,
            )?)
        })
        .await
    }

    pub async fn rename(&self, id: RuleId, name: String) -> Result<RuleRow, RulesError> {
        self.change(move |store, now_ms| Ok(store.rename_rule(id, &name, now_ms)?))
            .await
    }

    pub async fn set_limits(&self, id: RuleId, limits: RuleLimits) -> Result<RuleRow, RulesError> {
        self.change(move |store, now_ms| {
            Ok(store.set_limits(
                id,
                limits.max_actions_per_run.get(),
                limits.grace_seconds,
                now_ms,
            )?)
        })
        .await
    }

    pub async fn move_to(&self, id: RuleId, position: u32) -> Result<(), RulesError> {
        self.change(move |store, _| Ok(store.move_rule(id, position)?))
            .await
    }

    pub async fn delete(&self, id: RuleId) -> Result<(), RulesError> {
        self.change(move |store, _| Ok(store.delete_rule(id)?))
            .await
    }

    /// Turns a rule off, or has it only record. Enabling one takes
    /// [`Self::confirm_enable`].
    pub async fn set_mode(&self, id: RuleId, mode: UnconfirmedMode) -> Result<RuleRow, RulesError> {
        let mode = match mode {
            UnconfirmedMode::Disabled => RuleMode::Disabled,
            UnconfirmedMode::DryRun => RuleMode::DryRun,
        };
        self.change(move |store, now_ms| Ok(store.set_mode(id, mode, None, None, now_ms)?))
            .await
    }

    /// Counts what the rule matches, for the operator to confirm.
    pub async fn enable_counts(&self, id: RuleId) -> Result<EnableCounts, RulesError> {
        let revision = self.read(move |store| Ok(store.rule(id)?.revision)).await?;
        let mut counts = EnableCounts {
            revision,
            matches: 0,
            private: 0,
            short_of_goal: 0,
        };
        let mut after = None;
        loop {
            let page = self
                .read(move |store| Ok(store.candidates_page(id, after, MAX_PAGE)?))
                .await?;
            let jobs: Vec<JobId> = page.iter().map(|candidate| candidate.job_id).collect();
            after = jobs.last().copied();
            counts.matches = counts.matches.saturating_add(jobs.len() as u32);
            for source in &self.shared.sources {
                for facts in source.facts_of(&jobs, FactMask::enable_counts()) {
                    counts.private += u32::from(facts.is_private());
                    counts.short_of_goal += u32::from(facts.short_of_goal());
                }
            }
            if jobs.len() < MAX_PAGE as usize {
                return Ok(counts);
            }
        }
    }

    /// Enables a rule still at `revision` that matches `matches` jobs, as
    /// [`Self::enable_counts`] gave them.
    pub async fn confirm_enable(
        &self,
        id: RuleId,
        revision: Revision,
        matches: u32,
    ) -> Result<RuleRow, RulesError> {
        let baselines = Arc::clone(&self.shared.confirmed);
        self.change(move |store, now_ms| {
            let found = store.rule(id)?.revision;
            if found != revision {
                return Err(RulesError::RevisionMoved {
                    given: revision,
                    found,
                });
            }
            let found = store
                .candidate_counts()?
                .into_iter()
                .find_map(|(rule, count)| (rule == id).then_some(count))
                .unwrap_or(0);
            if found != matches {
                return Err(RulesError::MatchesMoved {
                    given: matches,
                    found,
                });
            }
            // Before the rule is enabled, so that the pass never sees it so
            // without.
            baselines
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id, matches as usize);
            let confirmed = Confirmed {
                revision,
                count: matches,
            };
            Ok(store.set_mode(id, RuleMode::Enabled, None, Some(confirmed), now_ms)?)
        })
        .await
    }

    /// Checks a rule as a new one and judges one job by it. Stores nothing.
    pub async fn try_rule(&self, source: NewSource, job: JobId) -> Result<TryOutcome, RulesError> {
        let facts = self
            .shared
            .sources
            .iter()
            .find_map(|source| source.facts_of(&[job], FactMask::ALL).pop());
        let Some(facts) = facts else {
            self.prepare(None, source).await?;
            return Ok(TryOutcome::NoSuchJob);
        };
        Ok(self
            .shared
            .judge
            .try_rule(source, facts.to_input())
            .await??)
    }

    /// A page of the jobs that match a rule, those after `after`.
    pub async fn candidates(
        &self,
        id: RuleId,
        after: Option<JobId>,
        limit: u32,
    ) -> Result<Vec<Candidate>, RulesError> {
        self.read(move |store| Ok(store.candidates_page(id, after, limit)?))
            .await
    }

    /// A page of what was done, newest first.
    pub async fn actions(
        &self,
        filter: ActionFilter,
        before: Option<(i64, ActionId)>,
        limit: u32,
    ) -> Result<Vec<Action>, RulesError> {
        self.read(move |store| Ok(store.actions_page(filter, before, limit)?))
            .await
    }

    /// Deletes the oldest actions from before `before_ms`, one batch. How many
    /// went: the caller asks again until fewer than [`PRUNE_BATCH`] do.
    pub async fn prune_actions(&self, before_ms: i64) -> Result<u32, RulesError> {
        self.read(move |store| Ok(store.prune_actions(before_ms, PRUNE_BATCH)?))
            .await
    }

    /// Where the rules are kept, for a caller that only reads.
    pub fn store(&self) -> &RulesStore<D> {
        &self.shared.store
    }

    #[cfg(test)]
    pub(crate) fn shared(&self) -> &Shared<S, A, C, D> {
        &self.shared
    }
}

/// A mode that takes no confirmation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnconfirmedMode {
    Disabled,
    DryRun,
}
