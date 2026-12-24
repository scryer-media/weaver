// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::builder::{FormOutput, RowProblem};
use crate::limits::Limits;
use crate::output::{Heads, OutputProblem};
use crate::value::ScalarKind;

/// The names of one kind a family has, as a closed enum: its fields, its facts
/// or its outputs.
pub trait Name: Copy + Eq + Ord + core::fmt::Debug + Send + Sync + 'static {
    /// What a rule's text calls it.
    fn name(self) -> &'static str;
    /// The number a stored form carries. One that was ever stored is never
    /// changed, nor given to another name.
    fn code(self) -> u8;
    /// The name of that code, when the family has one.
    fn from_code(code: u8) -> Option<Self>;
}

/// A field or fact a rule may read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldSpec<N> {
    pub field: N,
    pub kind: ScalarKind,
    /// Every text it, or an item of it, may hold. Empty when any text will do.
    pub choices: &'static [&'static str],
    /// Whether the input may leave it out. True of every fact.
    pub missing: bool,
}

/// An output a rule may set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadSpec<H> {
    pub head: H,
    pub kind: HeadKind,
    /// Whether what it asks for cannot be undone.
    pub destructive: bool,
}

/// The type of an output and its bounds. The type also fixes what the output
/// is when a rule leaves it undefined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadKind {
    /// `false` when undefined.
    Flag,
    /// A whole number from zero to `max`. Nothing when undefined.
    Uint { max: u64 },
    /// At most `max_len` bytes of UTF-8. Nothing when undefined.
    Text { max_len: usize },
    /// At most `max_items` texts of at most `max_len` bytes of UTF-8 each. No
    /// items when undefined.
    TextList { max_items: usize, max_len: usize },
}

/// One kind of rule: what it is asked about, what it may read, what it may
/// set, and what its outputs mean.
pub trait Family: Copy + Eq + core::fmt::Debug + 'static {
    /// The name in the package path and in logs.
    const NAME: &'static str;
    /// The input section whose fields are always known.
    const SUBJECT: &'static str;
    /// What a rule may read as `input.<SUBJECT>.<name>`.
    type Field: Name;
    /// Every one of them, with what it holds.
    const FIELDS: &'static [FieldSpec<Self::Field>];
    /// What a rule may read as `input.facts.<name>`.
    type Fact: Name;
    /// Every one of them, with what it holds.
    const FACTS: &'static [FieldSpec<Self::Fact>];
    /// The outputs a rule may set.
    type Head: Name;
    /// Every one of them, with its type and bounds.
    const HEADS: &'static [HeadSpec<Self::Head>];
    /// Why a fact is unknown.
    type Reason: Copy + Eq + Ord + core::fmt::Debug + Send + Sync + 'static;
    /// What a rule decided.
    type Decision;

    fn limits() -> Limits;

    /// Reads a decision from the outputs of a rule that set at least one.
    fn decide(heads: &Heads<'_, Self>) -> Result<Self::Decision, OutputProblem<Self::Head>>;

    /// What the family would refuse in the outputs of a form, each of which
    /// keeps to its own bounds.
    fn form_problems(outputs: &[FormOutput<'_, Self::Head>]) -> Vec<RowProblem> {
        let _ = outputs;
        Vec::new()
    }
}
