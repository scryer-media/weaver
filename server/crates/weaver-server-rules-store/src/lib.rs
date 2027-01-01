// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Rules as the database keeps them: their rows, the text of each revision,
// the jobs that match them and the record of what was done.

pub mod model;
pub mod store;
#[cfg(test)]
mod tests;

pub use model::{
    Action, ActionFilter, ActionId, ActionKind, ActionResult, ActionValue, Candidate,
    CandidateState, Confirmed, DryRunReason, JobId, KEPT_REVISIONS, LoadedSource,
    MAX_BUILDER_MODEL_BYTES, MAX_NAME_BYTES, MAX_PAGE, MAX_REGO_BYTES, MAX_RULES,
    MAX_VALUE_TEXT_BYTES, NewAction, PRUNE_BATCH, Revision, RuleFamily, RuleId, RuleMode, RuleRow,
    RuleSource, RulesStoreError, ScriptRun, StoredColumn, StoredValue,
};
pub use store::{RulesStore, stop_restored_rules};
