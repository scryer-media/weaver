// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use crate::family::Family;

/// Identifies a rule. It is part of the rule's package path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RuleId(pub u32);

/// Counts the saved versions of a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(pub u32);

/// A rule as the operator wrote it.
#[derive(Debug, Clone, Copy)]
pub struct RuleSource<'a> {
    pub id: RuleId,
    pub revision: Revision,
    pub rego: &'a str,
}

/// The BLAKE3 hash of a rule's stored source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceHash(pub [u8; 32]);

impl SourceHash {
    pub(crate) fn of(rego: &str) -> Self {
        Self(*blake3::hash(rego.as_bytes()).as_bytes())
    }
}

/// What a rule reads, learned from its source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reads<F: Family> {
    pub fields: BTreeSet<F::Field>,
    pub facts: BTreeSet<F::Fact>,
}

impl<F: Family> Default for Reads<F> {
    fn default() -> Self {
        Self {
            fields: BTreeSet::new(),
            facts: BTreeSet::new(),
        }
    }
}

/// First component of every package path.
pub(crate) const PACKAGE_ROOT: &str = "weaver";

/// Last component of a rule's package path.
pub(crate) fn package_leaf(id: RuleId) -> String {
    format!("rule_{}", id.0)
}

/// The package a rule is loaded under.
pub(crate) fn rule_package<F: Family>(id: RuleId) -> String {
    format!("{PACKAGE_ROOT}.{}.{}", F::NAME, package_leaf(id))
}
