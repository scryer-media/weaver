// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The fields of one GraphQL type a resolver reads for only when a request
// selects them, each under its name in the schema.
#[macro_export]
macro_rules! selected_fields {
    ($(#[$meta:meta])* $fields:ident of $type:literal { $($name:ident => $field:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $fields {
            $($name,)+
        }

        #[allow(dead_code)]
        impl $fields {
            pub const TYPE: &'static str = $type;
            pub const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$name => $field,)+
                }
            }

            // What `selection`, one of the type, asks of the field.
            pub fn within<'a>(
                self,
                selection: &graphql_turbo::Lookahead<'a>,
            ) -> graphql_turbo::Lookahead<'a> {
                selection.field(self.name())
            }

            // Whether `selection`, one of the type, asks for the field.
            pub fn asked(self, selection: &graphql_turbo::Lookahead<'_>) -> bool {
                selection.field(self.name()).exists()
            }

            // Whether `selection` asks for any of the fields here.
            pub fn any_asked(selection: &graphql_turbo::Lookahead<'_>) -> bool {
                Self::ALL.iter().any(|field| field.asked(selection))
            }

            // The field a request names `name`. None for one not here.
            pub fn named(name: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|field| field.name() == name)
            }
        }
    };
}

pub use selected_fields;
