// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::{Deserialize, Serialize};

// The id a secret is stored under. It outlives a rename.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct SecretId(String);

impl SecretId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

// A link from an input to a secret, as an input shows it.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretRef {
    pub id: String,
    pub name: String,
}

// What may link a secret, in the order its uses are listed.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub enum SecretUseKind {
    ScriptJob,
    Webhook,
    SearchSource,
}

impl SecretUseKind {
    pub const ALL: [Self; 3] = [Self::ScriptJob, Self::Webhook, Self::SearchSource];
}

// Something that links a secret.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SecretUse {
    pub kind: SecretUseKind,
    pub id: String,
    pub name: String,
}
