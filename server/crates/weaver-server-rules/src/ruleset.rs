// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rules in force, ready to judge.

use weaver_rules::Engine;
use weaver_rules::job::Job;
use weaver_server_rules_store::{Revision, RuleId, RuleMode, RuleRow};

use crate::facts::FactMask;

/// A rule that judges jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub id: RuleId,
    pub revision: Revision,
    pub mode: RuleMode,
    pub position: u32,
    /// What it reads.
    pub mask: FactMask,
    pub max_actions_per_run: u32,
    /// How long a job must have matched before it is acted on.
    pub grace_ms: i64,
}

/// Every rule that is not disabled and passed its check, by position.
pub struct RuleSet {
    pub engine: Engine<Job>,
    pub rules: Vec<Held>,
    /// Counts the sets built.
    pub revision: u64,
}

pub(crate) fn engine_id(id: RuleId) -> weaver_rules::RuleId {
    weaver_rules::RuleId(id.0)
}

pub(crate) fn engine_revision(revision: Revision) -> weaver_rules::Revision {
    weaver_rules::Revision(revision.0)
}

pub(crate) fn grace_ms(row: &RuleRow) -> i64 {
    i64::from(row.grace_seconds) * 1_000
}

impl RuleSet {
    /// The rules `engine` holds, as `rows` has them now. One saved or disabled
    /// since its text was read is left out: that change builds the next set.
    pub(crate) fn new(engine: Engine<Job>, rows: &[RuleRow], revision: u64) -> Self {
        let rules = rows
            .iter()
            .filter(|row| match row.mode {
                RuleMode::Disabled => false,
                RuleMode::DryRun | RuleMode::Enabled => true,
            })
            .filter_map(|row| {
                let loaded = engine.rules().iter().find(|loaded| {
                    loaded.id == engine_id(row.id)
                        && loaded.revision == engine_revision(row.revision)
                })?;
                Some(Held {
                    id: row.id,
                    revision: row.revision,
                    mode: row.mode,
                    position: row.position,
                    mask: FactMask::of(&loaded.reads),
                    max_actions_per_run: row.max_actions_per_run,
                    grace_ms: grace_ms(row),
                })
            })
            .collect();
        Self {
            engine,
            rules,
            revision,
        }
    }

    /// Whether any rule reads how many hours something is ago or took.
    pub(crate) fn reads_hours(&self) -> bool {
        !(self.wanted() & FactMask::HOURS).is_empty()
    }

    /// Everything any rule reads.
    pub fn wanted(&self) -> FactMask {
        self.rules
            .iter()
            .fold(FactMask::EMPTY, |mask, rule| mask | rule.mask)
    }
}
