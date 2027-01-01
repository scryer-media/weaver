// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A word of a closed set as a stored record holds it.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use weaver_server_base::operations::storage::StorageKind;
use weaver_server_base::sql_engine::SqlEngine;

use super::model::ActiveStatus;

pub trait ClosedWord: Copy {
    fn word(self) -> &'static str;
    fn of_word(word: &str) -> Option<Self>;
}

// A word this version does not know, one a later version wrote, is kept, so
// the record reads and writes back as it was.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredWord<T> {
    Known(T),
    Unknown(String),
}

impl<T: ClosedWord> StoredWord<T> {
    pub fn read(word: String) -> Self {
        match T::of_word(&word) {
            Some(known) => Self::Known(known),
            None => Self::Unknown(word),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(known) => known.word(),
            Self::Unknown(word) => word,
        }
    }

    pub const fn known(&self) -> Option<T> {
        match self {
            Self::Known(known) => Some(*known),
            Self::Unknown(_) => None,
        }
    }
}

impl<T> Default for StoredWord<T> {
    fn default() -> Self {
        Self::Unknown(String::new())
    }
}

// A type with an `as_str` and a `parse` of its own, as a word a record holds.
#[macro_export]
macro_rules! closed_word {
    ($words:ty) => {
        impl $crate::jobs::stored_word::ClosedWord for $words {
            fn word(self) -> &'static str {
                self.as_str()
            }

            fn of_word(word: &str) -> Option<Self> {
                Self::parse(word)
            }
        }
    };
}

pub use closed_word;

closed_word!(ActiveStatus);
closed_word!(SqlEngine);
closed_word!(StorageKind);

impl<T> From<T> for StoredWord<T> {
    fn from(known: T) -> Self {
        Self::Known(known)
    }
}

impl<T: ClosedWord> Serialize for StoredWord<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de, T: ClosedWord> Deserialize<'de> for StoredWord<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::read)
    }
}
