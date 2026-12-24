// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Forms filled in and judged, for any family.
#![allow(dead_code)] // Each test binary uses its own part of this.

use std::time::Duration;

use weaver_rules::builder::{Comparison, Condition, Join, Model, Output, Section, write};
use weaver_rules::{Engine, Family, Input, Limits, Outcome, Revision, RuleId, RuleSource, check};

pub fn condition(section: Section, name: &str, comparison: Comparison, value: &str) -> Condition {
    Condition {
        section,
        name: name.to_owned(),
        comparison,
        value: value.to_owned(),
        values: Vec::new(),
    }
}

pub fn among(section: Section, name: &str, comparison: Comparison, values: &[&str]) -> Condition {
    Condition {
        values: owned(values),
        ..condition(section, name, comparison, "")
    }
}

pub fn output<H>(head: H, value: &str) -> Output<H> {
    Output {
        head,
        value: value.to_owned(),
        values: Vec::new(),
    }
}

pub fn list<H>(head: H, values: &[&str]) -> Output<H> {
    Output {
        values: owned(values),
        ..output(head, "")
    }
}

fn owned(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

pub fn all<H>(conditions: Vec<Condition>, outputs: Vec<Output<H>>) -> Model<H> {
    Model {
        join: Join::All,
        conditions,
        outputs,
    }
}

pub const ID: RuleId = RuleId(3);

/// The source of a form that must be a sound rule.
#[track_caller]
pub fn sound<F: Family>(model: &Model<F::Head>) -> String {
    let rego = write::<F>(ID, model).unwrap_or_else(|problems| panic!("{problems:?}\n{model:?}"));
    if let Err(diagnostics) = check::<F>(ID, &rego) {
        panic!("{diagnostics:?}\n{rego}");
    }
    rego
}

/// What comes of a form on one input.
#[track_caller]
pub fn judge<F: Family>(model: &Model<F::Head>, input: &Input<F>) -> Outcome<F> {
    judge_rego(&sound::<F>(model), input)
}

/// What comes of a rule on one input, with time for any machine to finish.
#[track_caller]
pub fn judge_rego<F: Family>(rego: &str, input: &Input<F>) -> Outcome<F> {
    let limits = Limits {
        eval_time: Duration::from_secs(3600),
        ..F::limits()
    };
    let rule = RuleSource {
        id: ID,
        revision: Revision(1),
        rego,
    };
    let (engine, refused) = Engine::<F>::build_with_limits(&[rule], limits);
    assert_eq!(refused, []);
    let mut out = Vec::new();
    engine.evaluator().judge(input, |_| true, &mut out);
    out.remove(0).outcome
}

/// The decision of an outcome that must be one.
#[track_caller]
pub fn decided<F: Family>(outcome: Outcome<F>) -> F::Decision {
    match outcome {
        Outcome::Decided(decision) => decision,
        Outcome::NoMatch => panic!("no match"),
        Outcome::Held(facts) => panic!("held for {facts:?}"),
        Outcome::Failed(failure) => panic!("failed: {failure:?}"),
    }
}
