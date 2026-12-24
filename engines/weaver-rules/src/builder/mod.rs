// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A rule described as a form. This crate alone writes it as Rego.

use crate::family::{Family, FieldSpec, HeadKind, Name};
use crate::value::{Scalar, ScalarKind};

mod binary;
mod codes;
mod operand;
mod write;

pub use binary::{Coded, DecodeError, EncodeError, decode, encode};
pub use codes::{Comparison, Join, OperandKind, Problem, Section};
pub use write::write;

/// Most conditions in one form.
pub const MAX_CONDITIONS: usize = 16;
/// Most texts in one operand or output.
pub const MAX_SET_ITEMS: usize = 32;
/// Bytes in one number or text.
pub const MAX_OPERAND_BYTES: usize = 256;
/// Bytes in the stored form of a [`Model`].
pub const MAX_MODEL_BYTES: usize = 65_536;

/// A form as it was filled in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Model<F: Family> {
    pub join: Join,
    pub conditions: Vec<Condition<F>>,
    pub outputs: Vec<Output<F::Head>>,
}

/// What a condition looks at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry<F: Family> {
    Field(F::Field),
    Fact(F::Fact),
}

impl<F: Family> Entry<F> {
    pub fn section(self) -> Section {
        match self {
            Self::Field(_) => Section::Subject,
            Self::Fact(_) => Section::Facts,
        }
    }
}

/// One comparison of a field or fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition<F: Family> {
    pub entry: Entry<F>,
    pub comparison: Comparison,
    /// The number, as it was typed, or the text to compare with.
    pub value: String,
    /// The texts to compare with, where there may be more than one.
    pub values: Vec<String>,
}

/// One output to set when the conditions hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output<H> {
    pub head: H,
    /// The number, as it was typed, or the text. Unused for a flag.
    pub value: String,
    /// The texts of a list.
    pub values: Vec<String>,
}

/// What is wrong with one row of a form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowProblem {
    /// Counted from 0 within its own list.
    pub row: usize,
    pub problem: Problem,
}

/// An output of a form, read.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FormOutput<'a, H> {
    /// Its place among the outputs of the form, counted from 0.
    pub row: usize,
    pub head: H,
    /// A flag is `Bool(true)`.
    pub value: &'a Scalar,
}

/// Why a form cannot be written as a rule.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Problems {
    pub conditions: Vec<RowProblem>,
    pub outputs: Vec<RowProblem>,
    /// `TooMany` conditions, or `Empty` without a condition or an output.
    pub whole: Option<Problem>,
}

/// What a form may ask of a field, and what each comparison takes.
pub fn comparisons<N: Name>(field: &FieldSpec<N>) -> &'static [(Comparison, OperandKind)] {
    use Comparison::*;
    use OperandKind::{None, Number, Text, TextSet};

    // The last two are for a value that may be missing.
    let all: &'static [(Comparison, OperandKind)] = match field.kind {
        ScalarKind::Bool => &[
            (IsTrue, None),
            (IsFalse, None),
            (HasValue, None),
            (HasNoValue, None),
        ],
        ScalarKind::Int | ScalarKind::Uint | ScalarKind::Float => &[
            (Equals, Number),
            (NotEquals, Number),
            (GreaterThan, Number),
            (GreaterOrEqual, Number),
            (LessThan, Number),
            (LessOrEqual, Number),
            (HasValue, None),
            (HasNoValue, None),
        ],
        ScalarKind::Text if !field.choices.is_empty() => &[
            (Equals, Text),
            (NotEquals, Text),
            (IsOneOf, TextSet),
            (IsNotOneOf, TextSet),
            (HasValue, None),
            (HasNoValue, None),
        ],
        ScalarKind::Text => &[
            (Equals, Text),
            (NotEquals, Text),
            (Contains, Text),
            (NotContains, Text),
            (IsOneOf, TextSet),
            (IsNotOneOf, TextSet),
            (HasValue, None),
            (HasNoValue, None),
        ],
        ScalarKind::TextList => &[
            (Contains, Text),
            (NotContains, Text),
            (ContainsAny, TextSet),
            (ContainsNone, TextSet),
            (IsEmpty, None),
            (IsNotEmpty, None),
            (HasValue, None),
            (HasNoValue, None),
        ],
    };
    if field.missing {
        all
    } else {
        &all[..all.len() - 2]
    }
}

/// What a form for one family needs to know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema<F: Family> {
    pub fields: Vec<SchemaField<F>>,
    pub heads: Vec<SchemaHead<F::Head>>,
    pub max_conditions: usize,
    pub max_set_items: usize,
    pub max_operand_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaField<F: Family> {
    pub entry: Entry<F>,
    pub kind: ScalarKind,
    pub comparisons: &'static [(Comparison, OperandKind)],
    pub choices: &'static [&'static str],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaHead<H> {
    pub head: H,
    pub kind: HeadKind,
    pub destructive: bool,
}

impl<F: Family> SchemaField<F> {
    fn of<N: Name>(entry: Entry<F>, spec: &FieldSpec<N>) -> Self {
        Self {
            entry,
            kind: spec.kind,
            comparisons: comparisons(spec),
            choices: spec.choices,
        }
    }
}

pub fn schema<F: Family>() -> Schema<F> {
    let fields = F::FIELDS
        .iter()
        .map(|spec| SchemaField::of(Entry::Field(spec.field), spec));
    let facts = F::FACTS
        .iter()
        .map(|spec| SchemaField::of(Entry::Fact(spec.field), spec));
    let fields = fields.chain(facts).collect();
    let heads = F::HEADS
        .iter()
        .map(|spec| SchemaHead {
            head: spec.head,
            kind: spec.kind,
            destructive: spec.destructive,
        })
        .collect();
    Schema {
        fields,
        heads,
        max_conditions: MAX_CONDITIONS,
        max_set_items: MAX_SET_ITEMS,
        max_operand_bytes: MAX_OPERAND_BYTES,
    }
}
