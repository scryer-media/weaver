// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A closed set of words the API gives as text: an enum here, the word on the
// wire. The schema keeps the field a `String`, as it was released.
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

        impl From<$words> for async_graphql::Value {
            fn from(word: $words) -> Self {
                Self::from(word.as_str())
            }
        }

        impl async_graphql::OutputType for $words {
            fn type_name() -> std::borrow::Cow<'static, str> {
                <String as async_graphql::OutputType>::type_name()
            }

            fn create_type_info(registry: &mut async_graphql::registry::Registry) -> String {
                <String as async_graphql::OutputType>::create_type_info(registry)
            }

            async fn resolve(
                &self,
                _: &async_graphql::ContextSelectionSet<'_>,
                _: &async_graphql::Positioned<async_graphql::parser::types::Field>,
            ) -> async_graphql::ServerResult<async_graphql::Value> {
                Ok((*self).into())
            }
        }
    };
}

pub(crate) use wire_words;
