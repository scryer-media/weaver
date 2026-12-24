// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A family made up for the tests.
#![allow(dead_code)] // Each test binary uses its own part of this.

use std::time::Duration;

use weaver_rules::{
    Diagnostic, DiagnosticCode, Engine, Failure, Family, Field, Head, HeadKind, HeadSpec, Heads,
    Input, Judged, Limits, Observation, Outcome, OutputProblem, OutputProblemKind, Revision,
    RuleId, RuleSource, Scalar, ScalarKind, check,
};

#[derive(Debug)]
pub struct Thing;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    NotYet,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ThingHead {
    Keep,
    Limit,
    Note,
    Labels,
}

impl ThingHead {
    const ALL: [Self; 4] = [Self::Keep, Self::Limit, Self::Note, Self::Labels];
}

impl Head for ThingHead {
    fn name(self) -> &'static str {
        match self {
            Self::Keep => "keep",
            Self::Limit => "limit",
            Self::Note => "note",
            Self::Labels => "labels",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.name() == name)
    }

    fn code(self) -> u8 {
        match self {
            Self::Keep => 1,
            Self::Limit => 2,
            Self::Note => 3,
            Self::Labels => 4,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.code() == code)
    }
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

const fn head(head: ThingHead, kind: HeadKind) -> HeadSpec<ThingHead> {
    HeadSpec {
        head,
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
    type Head = ThingHead;
    const HEADS: &'static [HeadSpec<ThingHead>] = &[
        head(ThingHead::Keep, HeadKind::Flag),
        head(ThingHead::Limit, HeadKind::Uint { max: MAX_LIMIT }),
        head(ThingHead::Note, HeadKind::Text { max_len: NOTE_LEN }),
        head(
            ThingHead::Labels,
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

    fn decide(heads: &Heads<'_, Self>) -> Result<Decision, OutputProblem<ThingHead>> {
        let note = heads.text(ThingHead::Note)?;
        if note == Some(REFUSED_NOTE) {
            return Err(OutputProblem {
                head: ThingHead::Note,
                kind: OutputProblemKind::Refused,
            });
        }
        Ok(Decision {
            keep: heads.flag(ThingHead::Keep)?,
            limit: heads.uint(ThingHead::Limit)?,
            note: note.map(str::to_owned),
            labels: heads
                .text_list(ThingHead::Labels)?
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

pub const SHAPE: &str = r#"package weaver.job.rule_7
import rego.v1

keep if {
    input.facts.done
    input.facts.free > 0
    input.thing.name == "lamp"
}

labels := ["kept"] if keep
"#;

/// Each fails on a thing of size 0, in a loop under `with`.
pub const FAILS_UNDER_WITH: [&str; 2] = [
    "xs(n) := [80 / n]\n\
     keep if xs(input.thing.size)[_] > 0 with count as 5 with input.thing.name as \"other\"\n\
     limit := count(input.thing.labels)\n\
     note := input.thing.name",
    "xs(n) := [80 / n]\n\
     keep if xs(input.thing.size)[_] > 0 with object.get as 5",
];

/// An outcome, to compare.
#[derive(Debug, PartialEq)]
pub enum Seen {
    NoMatch,
    Decided(Decision),
    Held(Vec<(&'static str, Reason)>),
    Failed(Failure<ThingHead>),
}

pub fn seen(judged: Vec<Judged<Thing>>) -> Vec<(RuleId, Seen)> {
    judged
        .into_iter()
        .map(|judged| {
            let outcome = match judged.outcome {
                Outcome::NoMatch => Seen::NoMatch,
                Outcome::Decided(decision) => Seen::Decided(decision),
                Outcome::Held(facts) => Seen::Held(facts),
                Outcome::Failed(failure) => Seen::Failed(failure),
            };
            (judged.rule, outcome)
        })
        .collect()
}

pub fn sized(size: u64) -> Input<Thing> {
    let mut input = thing();
    input.field("size", Scalar::Uint(size));
    input
}

/// Rules of every kind of outcome, among them some that would get in each
/// other's way if they shared anything.
pub fn mixed_rules() -> Vec<String> {
    let mut rules: Vec<String> = [
        SHAPE,
        "keep if input.thing.name == \"nothing\"",
        "keep if input.facts.free > 3",
        "limit := 80 / input.thing.size",
        "keep if regex.match(`^l.*p$`, input.thing.name)",
        "keep if regex.match(`^c.*r$`, input.thing.name)",
        "helper(x) := x + 1\nlimit := helper(input.thing.size)",
        "helper(x) := x + 2\nlimit := helper(input.thing.size)",
        "helper := 3\nlimit := helper",
        "labels contains upper(l) if some l in input.thing.labels",
        "limit := n if { n := count(input.thing.labels) with input.thing.labels as [1, 2, 3] }",
        "own := 1\nlimit := 7 if data.weaver.thing.rule_12.own == 1",
        "default keep := false\nkeep if input.thing.size > 50",
        "limit := -1",
        "note := \"refused\"",
        "keep := true",
    ]
    .map(str::to_owned)
    .into();
    rules.extend(FAILS_UNDER_WITH.map(str::to_owned));
    rules.extend((0..12).map(|n| format!("limit := {n} if input.thing.size % 4 == {}", n % 4)));
    rules
}

/// Things that bring the mixed rules to every kind of outcome.
pub fn mixed_subjects() -> Vec<Input<Thing>> {
    let mut chair = sized(3);
    chair.field("name", Scalar::Text("chair".into()));
    chair.fact("free", Observation::Unknown(Reason::NotYet));
    let mut bare = Input::new();
    bare.field("size", Scalar::Uint(2));
    vec![thing(), sized(0), chair, sized(81), bare, thing()]
}
