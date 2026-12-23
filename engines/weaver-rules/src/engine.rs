// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::marker::PhantomData;
use std::collections::BTreeSet;
use std::sync::Arc;

use regorus::LimitError;
use regorus::utils::limits::ExecutionTimerConfig;

use crate::compile;
use crate::diagnostic::{Diagnostic, DiagnosticCode};
use crate::family::Family;
use crate::input::Input;
use crate::limits::Limits;
use crate::output::{Heads, OutputProblem};
use crate::rule::{Reads, Revision, RuleId, RuleSource, SourceHash};
use crate::validate::check_with;

/// The rules of one family, ready to judge. A clone shares them.
pub struct Engine<F> {
    shared: Arc<Shared>,
    family: PhantomData<fn() -> F>,
}

struct Shared {
    /// Holds every rule, already analysed.
    template: regorus::Engine,
    rules: Vec<Loaded>,
    /// What to evaluate for each rule, in the order of `rules`.
    decisions: Vec<String>,
    input_bytes: usize,
}

/// A rule the engine holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Loaded {
    pub id: RuleId,
    pub revision: Revision,
    pub hash: SourceHash,
    pub reads: Reads,
}

/// A rule the engine left out, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub id: RuleId,
    pub revision: Revision,
    pub diagnostics: Vec<Diagnostic>,
}

/// Judges subjects, one at a time.
pub struct Evaluator<F> {
    shared: Arc<Shared>,
    engine: regorus::Engine,
    family: PhantomData<fn() -> F>,
}

/// What came of one rule on one subject.
pub struct Judged<F: Family> {
    pub rule: RuleId,
    pub revision: Revision,
    pub outcome: Outcome<F>,
}

pub enum Outcome<F: Family> {
    /// The rule set no output.
    NoMatch,
    Decided(F::Decision),
    /// The rule reads these facts, which are unknown. It did not run.
    Held(Vec<(&'static str, F::Reason)>),
    Failed(Failure),
}

/// Why a rule came to no result on a subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    #[error("the rule ran out of time")]
    TimeLimit,
    #[error("the rule failed while it ran")]
    Runtime,
    #[error(transparent)]
    Output(OutputProblem),
    #[error("the input is {size} bytes, over the limit of {limit}")]
    InputTooLarge { size: usize, limit: usize },
}

impl<F> Clone for Engine<F> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            family: PhantomData,
        }
    }
}

impl<F: Family> Engine<F> {
    /// Loads every rule that [`crate::check`] accepts and returns the others.
    /// The caller's thread needs [`crate::MIN_STACK_BYTES`] of stack.
    pub fn build(rules: &[RuleSource<'_>]) -> (Self, Vec<Refused>) {
        Self::build_with_limits(rules, F::limits())
    }

    pub fn build_with_limits(rules: &[RuleSource<'_>], limits: Limits) -> (Self, Vec<Refused>) {
        let mut template = compile::engine();
        let mut loaded = Vec::with_capacity(rules.len());
        let mut refused = Vec::new();
        let mut taken = BTreeSet::new();
        for rule in rules {
            let added = if taken.contains(&rule.id) {
                Err(vec![unplaced(
                    DiagnosticCode::DuplicateRule,
                    "Another rule has the same id.".to_owned(),
                )])
            } else {
                check_with::<F>(rule.id, rule.rego, &limits).and_then(|(checked, text)| {
                    compile::load::<F>(&mut template, rule.id, text)
                        .map_err(|message| vec![unplaced(DiagnosticCode::Syntax, message)])?;
                    Ok(checked)
                })
            };
            match added {
                Ok(checked) => {
                    taken.insert(rule.id);
                    loaded.push(Loaded {
                        id: rule.id,
                        revision: rule.revision,
                        hash: checked.hash,
                        reads: checked.reads,
                    });
                }
                Err(diagnostics) => refused.push(Refused {
                    id: rule.id,
                    revision: rule.revision,
                    diagnostics,
                }),
            }
        }
        // Each rule was analysed alone, and none can name another, so this
        // finds nothing new. If it did, no rule could run.
        if let Err(message) = compile::prepare(&mut template) {
            template = compile::engine();
            refused.extend(loaded.drain(..).map(|rule| Refused {
                id: rule.id,
                revision: rule.revision,
                diagnostics: vec![unplaced(DiagnosticCode::Syntax, message.clone())],
            }));
        }
        template.set_execution_timer_config(ExecutionTimerConfig {
            limit: limits.eval_time,
            check_interval: limits.timer_check_interval,
        });
        let decisions = loaded
            .iter()
            .map(|rule| compile::decision_path::<F>(rule.id))
            .collect();
        let engine = Self {
            shared: Arc::new(Shared {
                template,
                rules: loaded,
                decisions,
                input_bytes: limits.input_bytes,
            }),
            family: PhantomData,
        };
        (engine, refused)
    }

    /// The rules held, in the order they were given.
    pub fn rules(&self) -> &[Loaded] {
        &self.shared.rules
    }

    pub fn evaluator(&self) -> Evaluator<F> {
        Evaluator {
            engine: self.shared.template.clone(),
            shared: Arc::clone(&self.shared),
            family: PhantomData,
        }
    }
}

/// A refusal that belongs to no place in the source.
fn unplaced(code: DiagnosticCode, text: String) -> Diagnostic {
    Diagnostic {
        code,
        line: None,
        column: None,
        text,
    }
}

impl<F: Family> Evaluator<F> {
    /// Judges a subject by every rule `wanted` selects and appends what came
    /// of each to `out`, in the engine's order. The caller's thread needs
    /// [`crate::MIN_STACK_BYTES`] of stack.
    pub fn judge(
        &mut self,
        input: &Input<F>,
        wanted: impl Fn(RuleId) -> bool,
        out: &mut Vec<Judged<F>>,
    ) {
        let Self { shared, engine, .. } = self;
        let size = input.size();
        let limit = shared.input_bytes;
        let mut input_set = false;
        for (rule, decision) in shared.rules.iter().zip(&shared.decisions) {
            if !wanted(rule.id) {
                continue;
            }
            let outcome = if size > limit {
                Outcome::Failed(Failure::InputTooLarge { size, limit })
            } else if let Some(unknown) = unknown_facts(&rule.reads, input) {
                Outcome::Held(unknown)
            } else {
                if !input_set {
                    engine.set_input(input.to_rego());
                    input_set = true;
                }
                run(engine, decision)
            };
            out.push(Judged {
                rule: rule.id,
                revision: rule.revision,
                outcome,
            });
        }
    }
}

/// The unknown facts a rule reads, when there are any.
fn unknown_facts<F: Family>(
    reads: &Reads,
    input: &Input<F>,
) -> Option<Vec<(&'static str, F::Reason)>> {
    let unknown: Vec<_> = reads
        .facts
        .iter()
        .filter_map(|fact| Some((*fact, input.unknown(fact)?)))
        .collect();
    (!unknown.is_empty()).then_some(unknown)
}

fn run<F: Family>(engine: &mut regorus::Engine, decision: &str) -> Outcome<F> {
    let decision = match engine.eval_rule(decision.to_owned()) {
        Ok(decision) => decision,
        Err(error) => return Outcome::Failed(failure(error.as_ref())),
    };
    let heads = Heads::new::<F>(&decision);
    for head in F::HEADS {
        if let Err(problem) = heads.check(head) {
            return Outcome::Failed(Failure::Output(problem));
        }
    }
    if F::HEADS.iter().all(|head| heads.at_default(head)) {
        return Outcome::NoMatch;
    }
    match F::decide(&heads) {
        Ok(decision) => Outcome::Decided(decision),
        Err(problem) => Outcome::Failed(Failure::Output(problem)),
    }
}

/// The one place an evaluation error is told apart.
///
/// Regorus returns its typed limit error, except from inside a function,
/// where only that error's text is left.
fn failure(error: &(dyn core::error::Error + Send + Sync + 'static)) -> Failure {
    let mut cause: Option<&(dyn core::error::Error + 'static)> = Some(error);
    while let Some(error) = cause {
        match error.downcast_ref::<LimitError>() {
            Some(LimitError::TimeLimitExceeded { .. }) => return Failure::TimeLimit,
            Some(_) => return Failure::Runtime,
            None => cause = error.source(),
        }
    }
    let sample = LimitError::TimeLimitExceeded {
        elapsed: core::time::Duration::ZERO,
        limit: core::time::Duration::ZERO,
    }
    .to_string();
    let named = sample.split('(').next().unwrap_or(&sample);
    if error.to_string().starts_with(named) {
        Failure::TimeLimit
    } else {
        Failure::Runtime
    }
}
