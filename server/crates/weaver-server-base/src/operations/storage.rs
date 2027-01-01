// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The words a storage volume and a configured storage root go by.

use crate::closed_words::{closed_words, serialize_as_word};

closed_words! {
    // What kind of storage a directory lies on.
    StorageKind {
        Solid => "ssd",
        Rotational => "platter",
        Network => "network",
        Unknown => "unknown",
    }
}
serialize_as_word!(StorageKind);

impl<'de> serde::Deserialize<'de> for StorageKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let word = String::deserialize(deserializer)?;
        Self::parse(&word).ok_or_else(|| serde::de::Error::custom("not a kind of storage"))
    }
}

impl StorageKind {
    // What the start-up profile's log lines and the diagnostics bundle
    // call it.
    pub const fn profile_name(self) -> &'static str {
        match self {
            Self::Solid => "Ssd",
            Self::Rotational => "Hdd",
            Self::Network => "Network",
            Self::Unknown => "Unknown",
        }
    }
}

// The configured storage roots whose free space the runtime tracks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageRoot {
    Data,
    Intermediate,
    Complete,
}
serialize_as_word!(StorageRoot);

impl StorageRoot {
    pub const ALL: [Self; 3] = [Self::Data, Self::Intermediate, Self::Complete];

    // Stable label for metrics and logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::Intermediate => "intermediate",
            Self::Complete => "complete",
        }
    }

    pub const fn label(self) -> &'static str {
        self.as_str()
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Data => 0,
            Self::Intermediate => 1,
            Self::Complete => 2,
        }
    }
}
