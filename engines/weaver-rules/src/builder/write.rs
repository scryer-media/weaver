// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::fmt::Write;

use super::operand::{Range, TextRules, number, text, texts};
use super::{
    Comparison, Condition, Join, MAX_CONDITIONS, MAX_OPERAND_BYTES, MAX_SET_ITEMS, Model,
    OperandKind, Output, Problem, Problems, RowProblem, Section, comparisons,
};
use crate::family::{Family, Field, HeadKind};
use crate::references::FACTS;
use crate::rule::{RuleId, rule_package};
use crate::value::ScalarKind;

/// The rule that holds when the conditions do.
const MATCHED: &str = "matched";

/// Writes a form as the source of a rule, as [`crate::check`] takes it. The
/// same form always gives the same source.
pub fn write<F: Family>(id: RuleId, model: &Model) -> Result<String, Problems> {
    let mut problems = Problems {
        whole: if model.conditions.len() > MAX_CONDITIONS {
            Some(Problem::TooMany)
        } else if model.conditions.is_empty() || model.outputs.is_empty() {
            Some(Problem::Empty)
        } else {
            None
        },
        ..Problems::default()
    };
    let conditions = rows(&model.conditions, &mut problems.conditions, |condition| {
        write_condition::<F>(condition)
    });
    let mut taken = BTreeSet::new();
    let outputs = rows(&model.outputs, &mut problems.outputs, |output| {
        let first = taken.insert(output.head.as_str());
        let written = write_output::<F>(output)?;
        if first {
            Ok(written)
        } else {
            Err(Problem::Duplicate)
        }
    });
    if problems != Problems::default() {
        return Err(problems);
    }

    let mut rego = format!("package {}\n\nimport rego.v1\n", rule_package::<F>(id));
    let bodies = match model.join {
        Join::All => vec![conditions.concat()],
        Join::Any => conditions,
    };
    for body in bodies {
        // Writing to a string cannot fail.
        let _ = write!(rego, "\n{MATCHED} if {{\n{body}}}\n");
    }
    for output in outputs {
        let _ = write!(rego, "\n{output} if {MATCHED}\n");
    }
    Ok(rego)
}

/// Writes every row that can be and notes what is wrong with the others.
fn rows<'m, R>(
    rows: &'m [R],
    problems: &mut Vec<RowProblem>,
    mut write: impl FnMut(&'m R) -> Result<String, Problem>,
) -> Vec<String> {
    let mut written = Vec::with_capacity(rows.len());
    for (row, content) in rows.iter().enumerate() {
        match write(content) {
            Ok(text) => written.push(text),
            Err(problem) => problems.push(RowProblem { row, problem }),
        }
    }
    written
}

/// The lines of a rule body that hold when a condition does.
fn write_condition<F: Family>(condition: &Condition) -> Result<String, Problem> {
    let field = condition
        .section
        .catalog::<F>()
        .iter()
        .find(|field| field.name == condition.name)
        .ok_or(Problem::Unfinished)?;
    let (comparison, operand) = comparisons(field)
        .iter()
        .find(|(offered, _)| *offered == condition.comparison)
        .copied()
        .ok_or(Problem::Unfinished)?;
    let operand = write_operand(field, comparison, operand, condition)?;

    let section = match condition.section {
        Section::Subject => F::SUBJECT,
        Section::Facts => FACTS,
    };
    let name = field.name;
    let path = format!("input.{section}.{name}");
    let or_null = format!("object.get(input.{section}, \"{name}\", null)");
    let is_list = field.kind == ScalarKind::TextList;
    let shared = format!("count([x | some x in {path}; x in {{{operand}}}])");
    let holds = match comparison {
        Comparison::IsTrue => format!("{path} == true"),
        Comparison::IsFalse => format!("{path} == false"),
        Comparison::Equals => format!("{path} == {operand}"),
        Comparison::NotEquals => format!("{path} != {operand}"),
        Comparison::GreaterThan => format!("{path} > {operand}"),
        Comparison::GreaterOrEqual => format!("{path} >= {operand}"),
        Comparison::LessThan => format!("{path} < {operand}"),
        Comparison::LessOrEqual => format!("{path} <= {operand}"),
        Comparison::IsOneOf => format!("{path} in {{{operand}}}"),
        Comparison::IsNotOneOf => format!("not {path} in {{{operand}}}"),
        Comparison::Contains if is_list => format!("{operand} in {path}"),
        Comparison::Contains => format!("contains({path}, {operand})"),
        Comparison::NotContains if is_list => format!("not {operand} in {path}"),
        Comparison::NotContains => format!("not contains({path}, {operand})"),
        Comparison::ContainsAny => format!("{shared} > 0"),
        Comparison::ContainsNone => format!("{shared} == 0"),
        Comparison::IsEmpty => format!("count({path}) == 0"),
        Comparison::IsNotEmpty => format!("count({path}) > 0"),
        Comparison::HasValue => format!("{or_null} != null"),
        Comparison::HasNoValue => format!("{or_null} == null"),
    };
    // These hold of nothing at all, so there must be a value first.
    let needs_value = match comparison {
        Comparison::NotEquals
        | Comparison::IsNotOneOf
        | Comparison::NotContains
        | Comparison::ContainsNone
        | Comparison::IsEmpty => field.missing,
        Comparison::IsTrue
        | Comparison::IsFalse
        | Comparison::Equals
        | Comparison::GreaterThan
        | Comparison::GreaterOrEqual
        | Comparison::LessThan
        | Comparison::LessOrEqual
        | Comparison::IsOneOf
        | Comparison::Contains
        | Comparison::ContainsAny
        | Comparison::IsNotEmpty
        | Comparison::HasValue
        | Comparison::HasNoValue => false,
    };
    Ok(if needs_value {
        format!("    {or_null} != null\n    {holds}\n")
    } else {
        format!("    {holds}\n")
    })
}

fn write_operand(
    field: &Field,
    comparison: Comparison,
    kind: OperandKind,
    condition: &Condition,
) -> Result<String, Problem> {
    let rules = TextRules {
        max_len: MAX_OPERAND_BYTES,
        choices: field.choices,
        // Every text contains the empty one, and an empty item of a list is a slip.
        may_be_empty: field.kind == ScalarKind::Text
            && comparison != Comparison::Contains
            && comparison != Comparison::NotContains,
    };
    match kind {
        OperandKind::None => Ok(String::new()),
        OperandKind::Number => {
            let range = match field.kind {
                ScalarKind::Int => Range::Int,
                ScalarKind::Uint => Range::Uint { max: u64::MAX },
                ScalarKind::Float => Range::Float,
                // None of these is offered a number.
                ScalarKind::Bool | ScalarKind::Text | ScalarKind::TextList => {
                    return Err(Problem::Unfinished);
                }
            };
            number(&condition.value, range)
        }
        OperandKind::Text => text(&condition.value, rules),
        OperandKind::TextSet => texts(&condition.values, MAX_SET_ITEMS, rules),
    }
}

/// The head of a rule that sets an output.
fn write_output<F: Family>(output: &Output) -> Result<String, Problem> {
    let head = F::HEADS
        .iter()
        .find(|head| head.name == output.head)
        .ok_or(Problem::Unfinished)?;
    let rules = |max_len| TextRules {
        max_len,
        choices: &[],
        may_be_empty: false,
    };
    let value = match head.kind {
        HeadKind::Flag => "true".to_owned(),
        HeadKind::Uint { max } => number(&output.value, Range::Uint { max })?,
        HeadKind::Text { max_len } => text(&output.value, rules(max_len))?,
        HeadKind::TextList { max_items, max_len } => {
            format!("[{}]", texts(&output.values, max_items, rules(max_len))?)
        }
    };
    Ok(format!("{} := {value}", head.name))
}
