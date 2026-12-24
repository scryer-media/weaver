// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Loads checked sources into Regorus.

use crate::diagnostic::DiagnosticCause;
use crate::family::{Family, HeadKind, Name};
use crate::rule::{PACKAGE_ROOT, RuleId, package_leaf, rule_package};
use crate::source::LOADED_LENGTHS;

/// The rule of a wrapper package that gathers the outputs.
const DECISION: &str = "decision";

/// What Regorus calls a rule's source in its messages.
pub(crate) const SOURCE_NAME: &str = "rule";

/// Why a rule could not be loaded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum CompileError {
    /// Regorus refused it. Its errors carry a text alone, which is for display
    /// only.
    #[error("{detail}")]
    Regorus { detail: String },
}

impl CompileError {
    pub(crate) fn regorus(error: impl ToString) -> Self {
        Self::Regorus {
            detail: error.to_string(),
        }
    }
}

impl From<CompileError> for DiagnosticCause {
    fn from(error: CompileError) -> Self {
        match error {
            CompileError::Regorus { detail } => Self::Regorus { detail },
        }
    }
}

pub(crate) fn engine() -> regorus::Engine {
    let mut engine = regorus::Engine::new();
    engine.set_policy_length_config(LOADED_LENGTHS);
    engine.set_strict_builtin_errors(true);
    engine
}

/// Loads a rule's text and the wrapper that gathers its outputs.
pub(crate) fn load<F: Family>(
    engine: &mut regorus::Engine,
    id: RuleId,
    text: String,
) -> Result<(), CompileError> {
    engine
        .add_policy(SOURCE_NAME.to_owned(), text)
        .and_then(|_| engine.add_policy("wrapper".to_owned(), wrapper::<F>(id)))
        .map(drop)
        .map_err(CompileError::regorus)
}

/// Analyses everything loaded, which Regorus otherwise does at the first
/// evaluation.
pub(crate) fn prepare(engine: &mut regorus::Engine) -> Result<(), CompileError> {
    engine
        .eval_bool_query("true".to_owned(), false)
        .map(drop)
        .map_err(CompileError::regorus)
}

fn wrapper_package<F: Family>(id: RuleId) -> String {
    format!("{PACKAGE_ROOT}.{}.wrap.{}", F::NAME, package_leaf(id))
}

/// The path to evaluate for a rule's outputs.
pub(crate) fn decision_path<F: Family>(id: RuleId) -> String {
    format!("data.{}.{DECISION}", wrapper_package::<F>(id))
}

/// A package whose one rule holds every output, at its default when the
/// operator's rule leaves it undefined.
fn wrapper<F: Family>(id: RuleId) -> String {
    let rule = rule_package::<F>(id);
    let heads: Vec<String> = F::HEADS
        .iter()
        .map(|spec| {
            let default = match spec.kind {
                HeadKind::Flag => "false",
                HeadKind::Uint { .. } | HeadKind::Text { .. } => "null",
                HeadKind::TextList { .. } => "[]",
            };
            let name = spec.head.name();
            format!("  \"{name}\": object.get(data.{rule}, \"{name}\", {default})")
        })
        .collect();
    format!(
        "package {}\nimport rego.v1\n{DECISION} := {{\n{}\n}}\n",
        wrapper_package::<F>(id),
        heads.join(",\n")
    )
}
