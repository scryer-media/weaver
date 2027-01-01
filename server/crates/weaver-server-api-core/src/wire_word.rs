// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A closed set of words the API gives as text: an enum here, the word on the
// wire. The schema keeps the field a `String`, as it was released.
#[macro_export]
macro_rules! wire_words {
    ($(#[$meta:meta])* $words:ident { $($(#[$each:meta])* $name:ident => $word:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
        pub enum $words {
            $($(#[$each])* #[serde(rename = $word)] $name,)+
        }

        impl $words {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $word,)+
                }
            }
        }

        impl std::fmt::Display for $words {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl From<$words> for graphql_turbo::Value {
            fn from(word: $words) -> Self {
                Self::from(word.as_str())
            }
        }

        impl graphql_turbo::OutputType for $words {
            fn type_name() -> std::borrow::Cow<'static, str> {
                <String as graphql_turbo::OutputType>::type_name()
            }

            fn create_type_info(
                registry: &mut graphql_turbo::registry::Registry,
            ) -> graphql_turbo::registry::Text {
                <String as graphql_turbo::OutputType>::create_type_info(registry)
            }
        }

        impl graphql_turbo::Output for $words {
            fn view(&self) -> graphql_turbo::resolver_utils::View<'_> {
                graphql_turbo::resolver_utils::View::string(self.as_str())
            }
        }
    };
}

pub use wire_words;
