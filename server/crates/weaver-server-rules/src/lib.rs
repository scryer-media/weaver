// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rules service: when a rule is judged for a job, what happens on each
// outcome, and what is written. It reaches jobs through the ports alone.

pub mod facts;
mod judge;
mod ledger;
mod pass;
mod plan;
pub mod ports;
pub mod ruleset;
pub mod service;
#[cfg(test)]
mod tests;
mod writes;

pub use facts::{FactMask, JobFacts};
pub use judge::{JudgeStopped, NewSource, TryOutcome};
pub use pass::PASS_JOBS;
pub use ports::{Action, Changed, Clock, JobActions, JobSource, Planned};
pub use ruleset::{Held, RuleSet};
pub use service::{
    EnableCounts, Health, RuleDetail, RuleLimits, RuleView, RulesDatabase, RulesError,
    RulesService, StoredForm, UnconfirmedMode,
};
