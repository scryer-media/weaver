// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::marker::PhantomData;
use std::collections::BTreeSet;
use std::sync::Arc;

use regorus::utils::limits::ExecutionTimerConfig;
use regorus::{LimitError, Value};

use crate::compile;
use crate::diagnostic::{Diagnostic, DiagnosticCode};
use crate::family::{Family, Head};
use crate::input::Input;
use crate::limits::Limits;
use crate::output::{Heads, OutputProblem};
use crate::patterns;
use crate::rule::{Reads, Revision, RuleId, RuleSource, SourceHash};
use crate::validate::{Accepted, check_with};

/// The rules of one family, ready to judge. A clone shares them.
pub struct Engine<F> {
    shared: Arc<Shared>,
    family: PhantomData<fn() -> F>,
}

struct Shared {
    rules: Vec<Loaded>,
    /// How to run each rule, in the order of `rules`. None of these ever
    /// runs, so a clone starts clean.
    programs: Vec<Program>,
    input_bytes: usize,
}

/// One rule alone in an engine of its own, already analysed. A clone shares
/// the analysed rule and copies only the state of a run.
#[derive(Clone)]
struct Program {
    engine: regorus::Engine,
    /// What to evaluate for the rule's outputs.
    decision: Arc<str>,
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
    /// In the order of the rules. A rule that fails can leave what it put in
    /// place of the input and of functions by `with`, so its program is
    /// replaced by a clean one.
    programs: Vec<Program>,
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
    Failed(Failure<F::Head>),
}

/// Why a rule came to no result on a subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Failure<H: Head> {
    #[error("the rule ran out of time")]
    TimeLimit,
    #[error("the rule failed while it ran")]
    Runtime,
    #[error(transparent)]
    Output(OutputProblem<H>),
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
        let mut loaded = Vec::with_capacity(rules.len());
        let mut programs = Vec::with_capacity(rules.len());
        let mut refused = Vec::new();
        let mut patterns = BTreeSet::new();
        let mut taken = BTreeSet::new();
        for rule in rules {
            let checked = if taken.contains(&rule.id) {
                Err(vec![Diagnostic {
                    code: DiagnosticCode::DuplicateRule,
                    line: None,
                    column: None,
                    text: "Another rule has the same id.".to_owned(),
                }])
            } else {
                check_with::<F>(rule.id, rule.rego, &limits)
            };
            match checked {
                Ok(Accepted {
                    checked,
                    mut engine,
                    patterns: matched,
                }) => {
                    engine.set_execution_timer_config(ExecutionTimerConfig {
                        limit: limits.eval_time,
                        check_interval: limits.timer_check_interval,
                    });
                    taken.insert(rule.id);
                    patterns.extend(matched);
                    programs.push(Program {
                        engine,
                        decision: compile::decision_path::<F>(rule.id).into(),
                    });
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
        patterns::compile_all(&patterns);
        let engine = Self {
            shared: Arc::new(Shared {
                rules: loaded,
                programs,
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

    /// Something to judge with. It shares the analysed rules and copies less
    /// than 1 KiB for each. The state a rule runs in is copied when the rule is
    /// first judged, and again after it fails.
    pub fn evaluator(&self) -> Evaluator<F> {
        Evaluator {
            programs: self.shared.programs.clone(),
            shared: Arc::clone(&self.shared),
            family: PhantomData,
        }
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
        let Self {
            shared, programs, ..
        } = self;
        let size = input.size();
        let limit = shared.input_bytes;
        // Built once, when the first rule runs. Every rule shares it.
        let mut value = None;
        let clean = shared.rules.iter().zip(&shared.programs);
        for ((rule, clean), program) in clean.zip(programs) {
            if !wanted(rule.id) {
                continue;
            }
            let outcome = if size > limit {
                Outcome::Failed(Failure::InputTooLarge { size, limit })
            } else if let Some(unknown) = unknown_facts(&rule.reads, input) {
                Outcome::Held(unknown)
            } else {
                let value = value.get_or_insert_with(|| input.to_rego());
                run(program, clean, value.clone())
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

fn run<F: Family>(program: &mut Program, clean: &Program, input: Value) -> Outcome<F> {
    program.engine.set_input(input);
    let decision = program.engine.eval_rule(program.decision.to_string());
    // An idle rule keeps no subject alive.
    program.engine.set_input(Value::Undefined);
    let decision = match decision {
        Ok(decision) => decision,
        Err(error) => {
            *program = clean.clone();
            return Outcome::Failed(failure(error.as_ref()));
        }
    };
    let heads = Heads::<F>::new(&decision);
    for spec in F::HEADS {
        if let Err(problem) = heads.check(spec.head) {
            return Outcome::Failed(Failure::Output(problem));
        }
    }
    if F::HEADS.iter().all(|spec| heads.at_default(spec.head)) {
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
fn failure<H: Head>(error: &(dyn core::error::Error + Send + Sync + 'static)) -> Failure<H> {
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
