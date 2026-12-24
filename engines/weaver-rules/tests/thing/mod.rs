// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A family made up for the tests.
#![allow(dead_code)] // Each test binary uses its own part of this.

use std::time::Duration;

use weaver_rules::{
    Diagnostic, DiagnosticCode, Engine, Family, Field, Head, HeadKind, Heads, Input, Judged,
    Limits, Observation, Outcome, OutputProblem, OutputProblemKind, Revision, RuleId, RuleSource,
    Scalar, ScalarKind, check,
};

#[derive(Debug)]
pub struct Thing;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    NotYet,
    Unsupported,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decision {
    pub keep: bool,
    pub limit: Option<u64>,
    pub note: Option<String>,
    pub labels: Vec<String>,
}

pub const MAX_LIMIT: u64 = 1000;
pub const NOTE_LEN: usize = 8;
pub const LABELS: usize = 3;
pub const LABEL_LEN: usize = 6;
pub const INPUT_BYTES: usize = 200;
/// The note this family does not accept.
pub const REFUSED_NOTE: &str = "refused";

const fn field(name: &'static str, kind: ScalarKind) -> Field {
    Field {
        name,
        kind,
        choices: &[],
        missing: false,
    }
}

const fn fact(name: &'static str, kind: ScalarKind) -> Field {
    Field {
        missing: true,
        ..field(name, kind)
    }
}

const fn head(name: &'static str, kind: HeadKind) -> Head {
    Head {
        name,
        kind,
        destructive: false,
    }
}

impl Family for Thing {
    const NAME: &'static str = "thing";
    const SUBJECT: &'static str = "thing";
    const FIELDS: &'static [Field] = &[
        field("name", ScalarKind::Text),
        field("size", ScalarKind::Uint),
        field("labels", ScalarKind::TextList),
        field("shift", ScalarKind::Int),
        Field {
            choices: &["red", "blue"],
            ..field("color", ScalarKind::Text)
        },
        field("fragile", ScalarKind::Bool),
        field("weight", ScalarKind::Float),
    ];
    const FACTS: &'static [Field] = &[
        fact("ratio", ScalarKind::Float),
        fact("done", ScalarKind::Bool),
        fact("free", ScalarKind::Uint),
        fact("drift", ScalarKind::Int),
        fact("owner", ScalarKind::Text),
        Field {
            choices: &["new", "worn"],
            ..fact("condition", ScalarKind::Text)
        },
        fact("places", ScalarKind::TextList),
    ];
    const HEADS: &'static [Head] = &[
        head("keep", HeadKind::Flag),
        head("limit", HeadKind::Uint { max: MAX_LIMIT }),
        head("note", HeadKind::Text { max_len: NOTE_LEN }),
        head(
            "labels",
            HeadKind::TextList {
                max_items: LABELS,
                max_len: LABEL_LEN,
            },
        ),
    ];
    type Reason = Reason;
    type Decision = Decision;

    /// Time for any rule a test means to finish, on any machine.
    fn limits() -> Limits {
        Limits {
            eval_time: Duration::from_secs(3600),
            timer_check_interval: 64.try_into().unwrap(),
            source_bytes: 8000.try_into().unwrap(),
            source_lines: 200.try_into().unwrap(),
            source_columns: 2000.try_into().unwrap(),
            input_bytes: INPUT_BYTES,
        }
    }

    fn decide(heads: &Heads<'_>) -> Result<Decision, OutputProblem> {
        let note = heads.text("note")?;
        if note == Some(REFUSED_NOTE) {
            return Err(OutputProblem {
                head: "note",
                kind: OutputProblemKind::Refused,
            });
        }
        Ok(Decision {
            keep: heads.flag("keep")?,
            limit: heads.uint("limit")?,
            note: note.map(str::to_owned),
            labels: heads
                .text_list("labels")?
                .into_iter()
                .map(str::to_owned)
                .collect(),
        })
    }
}

pub fn keep() -> Decision {
    Decision {
        keep: true,
        ..Decision::default()
    }
}

pub const ID: RuleId = RuleId(7);

pub fn source(id: u32, rego: &str) -> RuleSource<'_> {
    RuleSource {
        id: RuleId(id),
        revision: Revision(1),
        rego,
    }
}

/// An engine that holds every rule given, numbered from 1.
pub fn engine(rules: &[&str]) -> Engine<Thing> {
    let rules: Vec<_> = (1..)
        .zip(rules)
        .map(|(id, rego)| source(id, rego))
        .collect();
    let (engine, refused) = Engine::build(&rules);
    assert_eq!(refused, [], "{rules:?}");
    engine
}

/// A thing with every field and fact known.
pub fn thing() -> Input<Thing> {
    let mut input = Input::new();
    input.field("name", Scalar::Text("lamp".into()));
    input.field("size", Scalar::Uint(40));
    input.field(
        "labels",
        Scalar::TextList(["red".into(), "old".into()].into()),
    );
    input.fact("ratio", Observation::Known(Scalar::Float(1.5)));
    input.fact("done", Observation::Known(Scalar::Bool(true)));
    input.fact("free", Observation::Known(Scalar::Uint(9)));
    input
}

pub fn judge_all(engine: &Engine<Thing>, input: &Input<Thing>) -> Vec<Judged<Thing>> {
    let mut out = Vec::new();
    engine.evaluator().judge(input, |_| true, &mut out);
    out
}

/// What comes of one rule on one thing.
pub fn judge_on(rego: &str, input: &Input<Thing>) -> Outcome<Thing> {
    let mut judged = judge_all(&engine(&[rego]), input);
    assert_eq!(judged.len(), 1);
    judged.remove(0).outcome
}

pub fn judge(rego: &str) -> Outcome<Thing> {
    judge_on(rego, &thing())
}

/// The decision of an outcome that must be one.
#[track_caller]
pub fn decided(outcome: &Outcome<Thing>) -> &Decision {
    match outcome {
        Outcome::Decided(decision) => decision,
        Outcome::NoMatch => panic!("no match"),
        Outcome::Held(facts) => panic!("held for {facts:?}"),
        Outcome::Failed(failure) => panic!("failed: {failure:?}"),
    }
}

#[track_caller]
pub fn refusals(rego: &str) -> Vec<Diagnostic> {
    check::<Thing>(ID, rego).expect_err(rego)
}

/// Each refusal's code and place.
#[track_caller]
pub fn places(rego: &str) -> Vec<(DiagnosticCode, Option<u32>, Option<u32>)> {
    refusals(rego)
        .into_iter()
        .map(|refusal| (refusal.code, refusal.line, refusal.column))
        .collect()
}

#[track_caller]
pub fn assert_refused(rego: &str, code: DiagnosticCode, line: u32, column: u32) {
    assert_eq!(places(rego), [(code, Some(line), Some(column))], "{rego}");
}
