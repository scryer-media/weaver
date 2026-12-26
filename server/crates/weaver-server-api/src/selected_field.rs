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

        #[allow(dead_code)]
        impl $fields {
            #[cfg(test)]
            pub(crate) const TYPE: &'static str = $type;
            pub(crate) const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub(crate) const fn name(self) -> &'static str {
                match self {
                    $(Self::$name => $field,)+
                }
            }

            // What `selection`, one of the type, asks of the field.
            pub(crate) fn within<'a>(
                self,
                selection: &graphql_turbo::Lookahead<'a>,
            ) -> graphql_turbo::Lookahead<'a> {
                selection.field(self.name())
            }

            // Whether `selection`, one of the type, asks for the field.
            pub(crate) fn asked(self, selection: &graphql_turbo::Lookahead<'_>) -> bool {
                selection.field(self.name()).exists()
            }

            // Whether `selection` asks for any of the fields here.
            pub(crate) fn any_asked(selection: &graphql_turbo::Lookahead<'_>) -> bool {
                Self::ALL.iter().any(|field| field.asked(selection))
            }

            // The field a request names `name`. None for one not here.
            pub(crate) fn named(name: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|field| field.name() == name)
            }
        }
    };
}

pub(crate) use selected_fields;

#[cfg(test)]
mod tests {
    use crate::auth::guards::ScriptRunQuery;
    use crate::auth::other_devices::OtherDevicesField;
    use crate::history::types::{HistoryAttributeField, HistoryItemField};
    use crate::posting::servers::PostingServerField;
    use crate::posting::types::{UploadJobField, UploadJobPageField, UploadTorrentTextField};
    use crate::proxies::i2p::accepted::{I2pNameField, I2pNamesPageField};
    use crate::proxies::i2p::{
        I2pBootstrapField, I2pListPreviewField, I2pRouterDetailField, I2pRouterStatusField,
        I2pSignerField,
    };
    use crate::schema::history_query::{HistoryPageField, JobDetailField};
    use crate::schema::jobs_query::{
        JobOutputTotalsField, QueueItemField, QueuePageField, QueueSnapshotField,
    };
    use crate::schema::rules_query::StandingField;
    use crate::schema::settings_query::{
        HardwareProfileField, TrackerRuleCertificateField, TrackerRuleField,
    };
    use crate::schema::system_query::{
        ServerHealthField, SystemInfoField, TorrentHistoryField, TorrentHistorySpanField,
    };
    use crate::torrents::cross_seed::CrossSeedPageField;
    use crate::torrents::mutation::SubmitTorrentField;
    use crate::torrents::query::TorrentPageField;
    use crate::torrents::search_sources::SearchSourceField;
    use crate::torrents::subscription::TorrentChangesField;
    use crate::torrents::{SharedTorrentField, TorrentField, TorrentUnpackingField};
    use crate::vpn_providers::VpnServerPageField;
    use crate::webhooks::{WebhookPageField, WebhookRowField};

    #[test]
    fn a_selected_field_is_named_as_the_schema_names_it() {
        let sdl = crate::context::export_schema_sdl().unwrap();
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
            CrossSeedPageField,
            HardwareProfileField,
            HistoryAttributeField,
            HistoryItemField,
            HistoryPageField,
            I2pBootstrapField,
            I2pListPreviewField,
            I2pNameField,
            I2pNamesPageField,
            I2pRouterDetailField,
            I2pRouterStatusField,
            I2pSignerField,
            JobDetailField,
            JobOutputTotalsField,
            OtherDevicesField,
            PostingServerField,
            QueueItemField,
            QueuePageField,
            QueueSnapshotField,
            ScriptRunQuery,
            SearchSourceField,
            ServerHealthField,
            SharedTorrentField,
            StandingField,
            SubmitTorrentField,
            SystemInfoField,
            TorrentChangesField,
            TorrentField,
            TorrentHistoryField,
            TorrentHistorySpanField,
            TorrentPageField,
            TorrentUnpackingField,
            TrackerRuleCertificateField,
            TrackerRuleField,
            UploadJobField,
            UploadJobPageField,
            UploadTorrentTextField,
            VpnServerPageField,
            WebhookPageField,
            WebhookRowField
        );
    }
}
