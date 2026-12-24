// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What one turn writes. A part leaves as it is written, so what the database
// did not take is written before anything else is judged.

use std::collections::{BTreeMap, BTreeSet};

use weaver_server_rules_store::{
    Candidate, DryRunReason, JobId, NewAction, Revision, RuleId, RuleMode, RulesStore,
    RulesStoreError,
};

use crate::service::RulesDatabase;

#[derive(Debug, Default)]
pub(crate) struct TurnWrites {
    /// Rules that matched too much, at the revision that did.
    pub(crate) mass_matched: BTreeMap<RuleId, Revision>,
    /// Jobs that are gone, whose matches go.
    pub(crate) removed_jobs: Vec<JobId>,
    /// Matches that ended.
    pub(crate) ended: BTreeMap<RuleId, Vec<JobId>>,
    pub(crate) matches: Vec<Candidate>,
    pub(crate) actions: Vec<NewAction>,
}

/// Whether the rules in the database are still those that were judged by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum Rules {
    AsJudged,
    Changed,
}

impl Rules {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::AsJudged, Self::AsJudged) => Self::AsJudged,
            (Self::Changed, _) | (_, Self::Changed) => Self::Changed,
        }
    }
}

/// How a write came out, when it need not be tried again.
enum Done<T> {
    Written(T),
    /// A rule it names was deleted.
    RuleGone,
    /// It can never be written.
    Refused,
}

// Only what the database itself could not do is worth another try.
fn done<T>(result: Result<T, RulesStoreError>) -> Result<Done<T>, RulesStoreError> {
    match result {
        Ok(value) => Ok(Done::Written(value)),
        Err(RulesStoreError::NotFound) => Ok(Done::RuleGone),
        Err(error @ RulesStoreError::State(_)) => Err(error),
        Err(
            error @ (RulesStoreError::NameTaken
            | RulesStoreError::NameInvalid
            | RulesStoreError::NulByte { .. }
            | RulesStoreError::TooManyRules
            | RulesStoreError::RegoTooLarge { .. }
            | RulesStoreError::BuilderModelTooLarge { .. }
            | RulesStoreError::ValueTextTooLong
            | RulesStoreError::ValueMismatch { .. }
            | RulesStoreError::RevisionConflict { .. }
            | RulesStoreError::RevisionsExhausted
            | RulesStoreError::ModeMismatch { .. }
            | RulesStoreError::DueMismatch { .. }
            | RulesStoreError::PositionOutOfRange
            | RulesStoreError::PageTooLarge
            | RulesStoreError::NumberTooLarge { .. }
            | RulesStoreError::UnknownStored { .. }),
        ) => {
            tracing::error!(%error, "the store refused what the rules service wrote");
            Ok(Done::Refused)
        }
    }
}

impl TurnWrites {
    pub(crate) fn is_empty(&self) -> bool {
        let Self {
            mass_matched,
            removed_jobs,
            ended,
            matches,
            actions,
        } = self;
        mass_matched.is_empty()
            && removed_jobs.is_empty()
            && ended.is_empty()
            && matches.is_empty()
            && actions.is_empty()
    }

    /// Writes every part and gives back what is left, with the error that
    /// stopped it. Blocks on the database.
    pub(crate) fn commit<D: RulesDatabase>(
        mut self,
        store: &RulesStore<D>,
        now_ms: i64,
    ) -> (Self, Result<Rules, RulesStoreError>) {
        let written = self.write(store, now_ms);
        (self, written)
    }

    fn write<D: RulesDatabase>(
        &mut self,
        store: &RulesStore<D>,
        now_ms: i64,
    ) -> Result<Rules, RulesStoreError> {
        let mut rules = Rules::AsJudged;
        while let Some((rule, revision)) = self.mass_matched.first_key_value() {
            rules = rules.and(back_to_dry_run(store, *rule, *revision, now_ms)?);
            self.mass_matched.pop_first();
        }
        if !self.removed_jobs.is_empty() {
            match done(store.remove_job_candidates(&self.removed_jobs))? {
                Done::Written(()) | Done::RuleGone | Done::Refused => self.removed_jobs.clear(),
            }
        }
        while let Some((rule, jobs)) = self.ended.first_key_value() {
            match done(store.remove_candidates(*rule, jobs))? {
                Done::Written(()) | Done::RuleGone | Done::Refused => {
                    self.ended.pop_first();
                }
            }
        }
        let recorded = write_rows(
            store,
            &mut self.matches,
            |row| row.rule_id,
            |rows| store.put_candidates(rows),
        )?;
        let logged = write_rows(
            store,
            &mut self.actions,
            |row| row.rule_id,
            |rows| store.record_actions(rows),
        )?;
        Ok(rules.and(recorded).and(logged))
    }
}

// Writes `rows` in one go, without those of a rule deleted meanwhile.
fn write_rows<T, D: RulesDatabase>(
    store: &RulesStore<D>,
    rows: &mut Vec<T>,
    rule_of: impl Fn(&T) -> RuleId,
    write: impl Fn(&[T]) -> Result<u32, RulesStoreError>,
) -> Result<Rules, RulesStoreError> {
    let mut rules = Rules::AsJudged;
    while !rows.is_empty() {
        match done(write(rows))? {
            Done::Written(written) => {
                // Those of a revision no longer in force are left out.
                if written as usize != rows.len() {
                    rules = Rules::Changed;
                }
                rows.clear();
            }
            Done::RuleGone => {
                rules = Rules::Changed;
                let kept: BTreeSet<RuleId> =
                    store.rules()?.into_iter().map(|rule| rule.id).collect();
                rows.retain(|row| kept.contains(&rule_of(row)));
            }
            Done::Refused => rows.clear(),
        }
    }
    Ok(rules)
}

// Puts a rule that matched too much back to a dry run, unless it was changed
// meanwhile. The caller holds off every other change of the rules.
fn back_to_dry_run<D: RulesDatabase>(
    store: &RulesStore<D>,
    id: RuleId,
    revision: Revision,
    now_ms: i64,
) -> Result<Rules, RulesStoreError> {
    let row = match done(store.rule(id))? {
        Done::Written(row) => row,
        Done::RuleGone | Done::Refused => return Ok(Rules::Changed),
    };
    if row.mode != RuleMode::Enabled || row.revision != revision {
        return Ok(Rules::Changed);
    }
    let reason = Some(DryRunReason::MassMatch);
    match done(store.set_mode(id, RuleMode::DryRun, reason, None, now_ms))? {
        Done::Written(_) => Ok(Rules::AsJudged),
        Done::RuleGone | Done::Refused => Ok(Rules::Changed),
    }
}
