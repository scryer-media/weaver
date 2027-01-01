// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;

use regorus::Value;
use regorus::value::Object;

use crate::family::{Family, FieldSpec, Name};
use crate::references::FACTS;
use crate::value::Scalar;

/// What is known of a fact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observation<T, R> {
    Known(T),
    /// The source answered: there is no value.
    Absent,
    /// Nobody could find out, and why.
    Unknown(R),
}

/// One subject, as the rules of a family see it.
///
/// The host supplies every fact of the family's catalog. A fact it leaves out
/// reads as absent.
pub struct Input<F: Family> {
    fields: BTreeMap<F::Field, Scalar>,
    facts: BTreeMap<F::Fact, Observation<Scalar, F::Reason>>,
}

impl<F: Family> Default for Input<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: Family> Input<F> {
    pub fn new() -> Self {
        Self {
            fields: BTreeMap::new(),
            facts: BTreeMap::new(),
        }
    }

    /// Sets `input.<SUBJECT>.<name>`. A kind other than the catalog's is a
    /// programmer error; a release build drops the value.
    pub fn field(&mut self, field: F::Field, value: Scalar) {
        let listed = lists(F::FIELDS, field, Some(&value));
        debug_assert!(
            listed,
            "{} is not a field of {} in that kind",
            field.name(),
            F::NAME
        );
        if listed {
            self.fields.insert(field, value);
        }
    }

    /// Sets `input.facts.<name>`, under the same rule as [`Self::field`].
    pub fn fact(&mut self, fact: F::Fact, value: Observation<Scalar, F::Reason>) {
        let known = match &value {
            Observation::Known(scalar) => Some(scalar),
            Observation::Absent | Observation::Unknown(_) => None,
        };
        let listed = lists(F::FACTS, fact, known);
        debug_assert!(
            listed,
            "{} is not a fact of {} in that kind",
            fact.name(),
            F::NAME
        );
        if listed {
            self.facts.insert(fact, value);
        }
    }

    /// The bytes this input counts toward [`crate::Limits::input_bytes`].
    pub fn size(&self) -> usize {
        let fields: usize = self.fields.values().map(Scalar::size).sum();
        let facts: usize = self.known_facts().map(|(_, value)| value.size()).sum();
        fields + facts
    }

    fn known_facts(&self) -> impl Iterator<Item = (F::Fact, &Scalar)> {
        self.facts.iter().filter_map(|(fact, value)| match value {
            Observation::Known(scalar) => Some((*fact, scalar)),
            Observation::Absent | Observation::Unknown(_) => None,
        })
    }

    /// Why a fact is unknown, when it is.
    pub(crate) fn unknown(&self, fact: F::Fact) -> Option<F::Reason> {
        match self.facts.get(&fact)? {
            Observation::Unknown(reason) => Some(*reason),
            Observation::Known(_) | Observation::Absent => None,
        }
    }

    pub(crate) fn to_rego(&self) -> Value {
        let fields = section(self.fields.iter().map(|(field, value)| (*field, value)));
        let facts = section(self.known_facts());
        Value::from(Object::from_iter([
            (Value::from(F::SUBJECT), fields),
            (Value::from(FACTS), facts),
        ]))
    }
}

fn lists<N: Name>(catalog: &[FieldSpec<N>], field: N, value: Option<&Scalar>) -> bool {
    catalog
        .iter()
        .any(|spec| spec.field == field && value.is_none_or(|value| value.kind() == spec.kind))
}

fn section<'a, N: Name>(entries: impl Iterator<Item = (N, &'a Scalar)>) -> Value {
    Value::from(Object::from_iter(
        entries.map(|(entry, value)| (Value::from(entry.name()), value.to_rego())),
    ))
}
