// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The fields of one GraphQL type a resolver reads for only when a request
// selects them, each under its name in the schema.
macro_rules! selected_fields {
    ($(#[$meta:meta])* $fields:ident of $type:literal { $($name:ident => $field:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum $fields {
            $($name,)+
        }

        impl $fields {
            #[cfg(test)]
            pub(crate) const TYPE: &'static str = $type;
            #[allow(dead_code)]
            pub(crate) const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub(crate) const fn name(self) -> &'static str {
                match self {
                    $(Self::$name => $field,)+
                }
            }

            // What `selection`, one of the type, asks of the field.
            pub(crate) fn within<'a>(
                self,
                selection: &async_graphql::Lookahead<'a>,
            ) -> async_graphql::Lookahead<'a> {
                selection.field(self.name())
            }
        }
    };
}

pub(crate) use selected_fields;

#[cfg(test)]
mod tests {
    use crate::auth::other_devices::OtherDevicesField;
    use crate::posting::servers::PostingServerField;
    use crate::posting::types::{UploadJobField, UploadJobPageField, UploadTorrentTextField};
    use crate::vpn_providers::VpnServerPageField;
    use crate::webhooks::{WebhookPageField, WebhookRowField};

    #[test]
    fn a_selected_field_is_named_as_the_schema_names_it() {
        let sdl = crate::context::export_schema_sdl();
        let named = |type_name: &str, names: Vec<&str>| {
            let (_, fields) = sdl
                .split_once(&format!("\ntype {type_name} {{"))
                .unwrap_or_else(|| panic!("no type {type_name}"));
            let (fields, _) = fields.split_once("\n}").expect("its end");
            for name in names {
                assert!(
                    fields.lines().any(|line| {
                        let line = line.trim();
                        line.starts_with(&format!("{name}:"))
                            || line.starts_with(&format!("{name}("))
                    }),
                    "{type_name} has no {name}"
                );
            }
        };
        macro_rules! check {
            ($($fields:ident),+) => {
                $(named(
                    $fields::TYPE,
                    $fields::ALL.iter().map(|field| field.name()).collect(),
                );)+
            };
        }
        check!(
            OtherDevicesField,
            PostingServerField,
            UploadJobField,
            UploadJobPageField,
            UploadTorrentTextField,
            VpnServerPageField,
            WebhookPageField,
            WebhookRowField
        );
    }
}
