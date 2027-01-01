// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A closed set of words that are stored, logged or sent: an enum here, and
// each variant's word beside it once.
#[macro_export]
macro_rules! closed_words {
    ($(#[$meta:meta])* $words:ident { $($(#[$each:meta])* $name:ident => $word:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $words {
            $($(#[$each])* $name,)+
        }

        impl $words {
            pub const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $word,)+
                }
            }

            pub fn parse(word: &str) -> Option<Self> {
                match word {
                    $($word => Some(Self::$name),)+
                    _ => None,
                }
            }
        }

        impl std::fmt::Display for $words {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(self.as_str())
            }
        }
    };
}

// Serialize a closed word as the word itself.
#[macro_export]
macro_rules! serialize_as_word {
    ($words:ty) => {
        impl serde::Serialize for $words {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }
    };
}

// Read a closed word back from the word itself; any other text is refused.
#[macro_export]
macro_rules! deserialize_as_word {
    ($words:ty) => {
        impl<'de> serde::Deserialize<'de> for $words {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let word =
                    <std::borrow::Cow<'de, str> as serde::Deserialize>::deserialize(deserializer)?;
                Self::parse(&word).ok_or_else(|| {
                    <D::Error as serde::de::Error>::custom(format_args!("unknown word {word:?}"))
                })
            }
        }
    };
}

pub use {closed_words, deserialize_as_word, serialize_as_word};
