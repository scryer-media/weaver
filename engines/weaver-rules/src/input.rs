// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;

use regorus::Value;
use regorus::value::Object;

use crate::family::{Family, Field};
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
    fields: BTreeMap<&'static str, Scalar>,
    facts: BTreeMap<&'static str, Observation<Scalar, F::Reason>>,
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

    /// Sets `input.<SUBJECT>.<name>`. A name or kind outside the family's
    /// catalog is a programmer error; a release build drops the value.
    pub fn field(&mut self, name: &'static str, value: Scalar) {
        let listed = lists(F::FIELDS, name, Some(&value));
        debug_assert!(listed, "{name} is not a field of {} in that kind", F::NAME);
        if listed {
            self.fields.insert(name, value);
        }
    }

    /// Sets `input.facts.<name>`, under the same rule as [`Self::field`].
    pub fn fact(&mut self, name: &'static str, value: Observation<Scalar, F::Reason>) {
        let known = match &value {
            Observation::Known(scalar) => Some(scalar),
            Observation::Absent | Observation::Unknown(_) => None,
        };
        let listed = lists(F::FACTS, name, known);
        debug_assert!(listed, "{name} is not a fact of {} in that kind", F::NAME);
        if listed {
            self.facts.insert(name, value);
        }
    }

    /// The bytes this input counts toward [`crate::Limits::input_bytes`].
    pub fn size(&self) -> usize {
        let fields: usize = self.fields.values().map(Scalar::size).sum();
        let facts: usize = self.known_facts().map(|(_, value)| value.size()).sum();
        fields + facts
    }

    fn known_facts(&self) -> impl Iterator<Item = (&'static str, &Scalar)> {
        self.facts.iter().filter_map(|(name, value)| match value {
            Observation::Known(scalar) => Some((*name, scalar)),
            Observation::Absent | Observation::Unknown(_) => None,
        })
    }

    /// Why a fact is unknown, when it is.
    pub(crate) fn unknown(&self, name: &str) -> Option<F::Reason> {
        match self.facts.get(name)? {
            Observation::Unknown(reason) => Some(*reason),
            Observation::Known(_) | Observation::Absent => None,
        }
    }

    pub(crate) fn to_rego(&self) -> Value {
        let fields = section(self.fields.iter().map(|(name, value)| (*name, value)));
        let facts = section(self.known_facts());
        Value::from(Object::from_iter([
            (Value::from(F::SUBJECT), fields),
            (Value::from(FACTS), facts),
        ]))
    }
}

fn lists(catalog: &[Field], name: &str, value: Option<&Scalar>) -> bool {
    catalog
        .iter()
        .any(|field| field.name == name && value.is_none_or(|value| value.kind() == field.kind))
}

fn section<'a>(entries: impl Iterator<Item = (&'static str, &'a Scalar)>) -> Value {
    Value::from(Object::from_iter(
        entries.map(|(name, value)| (Value::from(name), value.to_rego())),
    ))
}
