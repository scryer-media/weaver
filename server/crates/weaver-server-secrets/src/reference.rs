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

// What an edit makes of a secret something holds.
#[derive(Clone, PartialEq, Eq)]
pub enum SecretEdit {
    Keep,
    Clear,
    Set(String),
    // The named secret takes the place of what was typed.
    Link(SecretId),
}

// Never the secret itself.
impl std::fmt::Debug for SecretEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Keep => "Keep",
            Self::Clear => "Clear",
            Self::Set(_) => "Set(..)",
            Self::Link(_) => "Link(..)",
        })
    }
}

// What may link a secret, in the order its uses are listed.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub enum SecretUseKind {
    ScriptJob,
    Webhook,
    SearchSource,
    RssFeed,
    DnsServerList,
    IpFilter,
}

impl SecretUseKind {
    pub const ALL: [Self; 6] = [
        Self::ScriptJob,
        Self::Webhook,
        Self::SearchSource,
        Self::RssFeed,
        Self::DnsServerList,
        Self::IpFilter,
    ];
}

// Something that links a secret.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SecretUse {
    pub kind: SecretUseKind,
    pub id: String,
    pub name: String,
}
