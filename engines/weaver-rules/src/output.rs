// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::marker::PhantomData;

use regorus::Value;

use crate::family::{Family, HeadKind, Name};

/// 2^64, the first whole number a `u64` cannot hold.
const PAST_U64: f64 = 18_446_744_073_709_551_616.0;

/// The outputs of one rule on one subject, held to the family's catalog.
pub struct Heads<'a, F> {
    decision: &'a Value,
    family: PhantomData<fn() -> F>,
}

/// An output the family cannot use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("output `{}` {kind}", .head.name())]
pub struct OutputProblem<H: Name> {
    pub head: H,
    pub kind: OutputProblemKind,
}

/// What is wrong with an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OutputProblemKind {
    #[error("is not of the expected type")]
    WrongKind,
    #[error("is negative")]
    Negative,
    #[error("is not a whole number")]
    NotWhole,
    #[error("is too large")]
    TooLarge,
    #[error("is too long")]
    TooLong,
    #[error("has too many items")]
    TooMany,
    /// The family's own rejection.
    #[error("was refused")]
    Refused,
}

impl<'a, F: Family> Heads<'a, F> {
    pub(crate) fn new(decision: &'a Value) -> Self {
        Self {
            decision,
            family: PhantomData,
        }
    }

    /// Whether the rule set the flag.
    pub fn flag(&self, head: F::Head) -> Result<bool, OutputProblem<F::Head>> {
        match (self.listed(head), self.value(head)) {
            (Some(HeadKind::Flag), value) => read_flag(value),
            _ => Err(self.not_listed(head)),
        }
        .map_err(|kind| OutputProblem { head, kind })
    }

    /// The whole number the rule set.
    pub fn uint(&self, head: F::Head) -> Result<Option<u64>, OutputProblem<F::Head>> {
        match (self.listed(head), self.value(head)) {
            (Some(HeadKind::Uint { max }), value) => read_uint(value, max),
            _ => Err(self.not_listed(head)),
        }
        .map_err(|kind| OutputProblem { head, kind })
    }

    /// The text the rule set.
    pub fn text(&self, head: F::Head) -> Result<Option<&str>, OutputProblem<F::Head>> {
        match (self.listed(head), self.value(head)) {
            (Some(HeadKind::Text { max_len }), value) => read_text(value, max_len),
            _ => Err(self.not_listed(head)),
        }
        .map_err(|kind| OutputProblem { head, kind })
    }

    /// The texts the rule set. An array keeps its order; a set comes out
    /// sorted.
    pub fn text_list(&self, head: F::Head) -> Result<Vec<&str>, OutputProblem<F::Head>> {
        match (self.listed(head), self.value(head)) {
            (Some(HeadKind::TextList { max_items, max_len }), value) => {
                read_text_list(value, max_items, max_len)
            }
            _ => Err(self.not_listed(head)),
        }
        .map_err(|kind| OutputProblem { head, kind })
    }

    /// Whether the rule left this head at its default. The rule cannot set one
    /// the catalog does not have.
    pub(crate) fn at_default(&self, head: F::Head) -> bool {
        let Some(kind) = self.listed(head) else {
            return true;
        };
        match (kind, self.value(head)) {
            (_, Value::Undefined)
            | (HeadKind::Flag, Value::Bool(false))
            | (HeadKind::Uint { .. } | HeadKind::Text { .. }, Value::Null) => true,
            (HeadKind::TextList { .. }, Value::Array(items)) => items.is_empty(),
            (HeadKind::TextList { .. }, Value::Set(items)) => items.is_empty(),
            (
                HeadKind::Flag
                | HeadKind::Uint { .. }
                | HeadKind::Text { .. }
                | HeadKind::TextList { .. },
                _,
            ) => false,
        }
    }

    /// Checks a head against the catalog, so an output that breaks it is
    /// refused even when the family never reads it.
    pub(crate) fn check(&self, head: F::Head) -> Result<(), OutputProblem<F::Head>> {
        match self.listed(head) {
            Some(HeadKind::Flag) => self.flag(head).map(drop),
            Some(HeadKind::Uint { .. }) => self.uint(head).map(drop),
            Some(HeadKind::Text { .. }) => self.text(head).map(drop),
            Some(HeadKind::TextList { .. }) => self.text_list(head).map(drop),
            None => Err(OutputProblem {
                head,
                kind: self.not_listed(head),
            }),
        }
    }

    fn listed(&self, head: F::Head) -> Option<HeadKind> {
        F::HEADS
            .iter()
            .find(|spec| spec.head == head)
            .map(|spec| spec.kind)
    }

    /// Asking for a head the catalog does not have in that kind is a
    /// programmer error.
    fn not_listed(&self, head: F::Head) -> OutputProblemKind {
        debug_assert!(false, "{head:?} is not a head of that kind");
        OutputProblemKind::WrongKind
    }

    fn value(&self, head: F::Head) -> &'a Value {
        const UNDEFINED: &Value = &Value::Undefined;
        let Value::Object(heads) = self.decision else {
            return UNDEFINED;
        };
        let name = head.name();
        heads
            .iter()
            .find(|(key, _)| matches!(key, Value::String(key) if key.as_ref() == name))
            .map_or(UNDEFINED, |(_, value)| value)
    }
}

fn read_flag(value: &Value) -> Result<bool, OutputProblemKind> {
    match value {
        Value::Undefined => Ok(false),
        Value::Bool(value) => Ok(*value),
        _ => Err(OutputProblemKind::WrongKind),
    }
}

fn read_uint(value: &Value, max: u64) -> Result<Option<u64>, OutputProblemKind> {
    let number = match value {
        Value::Undefined | Value::Null => return Ok(None),
        Value::Number(number) => number,
        _ => return Err(OutputProblemKind::WrongKind),
    };
    let approximate = number.as_f64();
    if !number.is_positive() && approximate != Some(0.0) {
        return Err(OutputProblemKind::Negative);
    }
    if !number.is_integer() {
        return Err(OutputProblemKind::NotWhole);
    }
    // A float of 2^64 reads as the largest `u64`, so it is refused first.
    if approximate.is_some_and(|value| value >= PAST_U64) {
        return Err(OutputProblemKind::TooLarge);
    }
    match number.as_u64() {
        Some(exact) if exact <= max => Ok(Some(exact)),
        _ => Err(OutputProblemKind::TooLarge),
    }
}

fn read_text(value: &Value, max_len: usize) -> Result<Option<&str>, OutputProblemKind> {
    match value {
        Value::Undefined | Value::Null => Ok(None),
        value => bounded_text(value, max_len).map(Some),
    }
}

fn read_text_list(
    value: &Value,
    max_items: usize,
    max_len: usize,
) -> Result<Vec<&str>, OutputProblemKind> {
    let within = |count: usize| {
        if count > max_items {
            Err(OutputProblemKind::TooMany)
        } else {
            Ok(())
        }
    };
    match value {
        Value::Undefined => Ok(Vec::new()),
        Value::Array(items) => {
            within(items.len())?;
            items
                .iter()
                .map(|item| bounded_text(item, max_len))
                .collect()
        }
        Value::Set(items) => {
            within(items.len())?;
            items
                .iter_sorted()
                .map(|item| bounded_text(item, max_len))
                .collect()
        }
        _ => Err(OutputProblemKind::WrongKind),
    }
}

fn bounded_text(value: &Value, max_len: usize) -> Result<&str, OutputProblemKind> {
    match value {
        Value::String(text) if text.len() > max_len => Err(OutputProblemKind::TooLong),
        Value::String(text) => Ok(text),
        _ => Err(OutputProblemKind::WrongKind),
    }
}
