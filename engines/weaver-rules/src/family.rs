// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::builder::{FormOutput, RowProblem};
use crate::limits::Limits;
use crate::output::{Heads, OutputProblem};
use crate::value::ScalarKind;

/// A field or fact a rule may read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Field {
    pub name: &'static str,
    pub kind: ScalarKind,
    /// Every text it, or an item of it, may hold. Empty when any text will do.
    pub choices: &'static [&'static str],
    /// Whether the input may leave it out. True of every fact.
    pub missing: bool,
}

/// The outputs of a family, as a closed enum. The name is what a rule's text
/// calls an output, the code what a stored form keeps.
pub trait Head: Copy + Eq + Ord + core::fmt::Debug + Send + Sync + 'static {
    fn name(self) -> &'static str;
    /// The output of that name, when the family has one.
    fn from_name(name: &str) -> Option<Self>;
    /// The number a stored form carries. One that was ever stored is never
    /// changed, nor given to another output.
    fn code(self) -> u8;
    /// The output of that code, when the family has one.
    fn from_code(code: u8) -> Option<Self>;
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
pub trait Family: Sized + 'static {
    /// The name in the package path and in logs.
    const NAME: &'static str;
    /// The input section whose fields are always known.
    const SUBJECT: &'static str;
    /// Every `input.<SUBJECT>.<name>` a rule may read.
    const FIELDS: &'static [Field];
    /// Every `input.facts.<name>` a rule may read.
    const FACTS: &'static [Field];
    /// The outputs a rule may set.
    type Head: Head;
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
