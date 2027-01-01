// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#[cfg(test)]
mod tests {
    use crate::auth::other_devices::OtherDevicesField;
    use crate::history::query::{HistoryPageField, JobDetailField};
    use crate::jobs::query::{
        JobOutputTotalsField, QueueItemField, QueuePageField, QueueSnapshotField,
    };
    use crate::posting::servers::PostingServerField;
    use crate::posting::types::{UploadJobField, UploadJobPageField, UploadTorrentTextField};
    use crate::proxies::i2p::browsing::{I2pAddressBookNameField, I2pAddressBookPageField};
    use crate::proxies::i2p::names::I2pNameField;
    use crate::proxies::i2p::{I2pRouterDetailField, I2pRouterSettingsField, I2pRouterStatusField};
    use crate::rules::query::StandingField;
    use crate::settings::query::{
        HardwareProfileField, TrackerRuleCertificateField, TrackerRuleField,
    };
    use crate::system::query::{
        ServerHealthField, SystemInfoField, TorrentHistoryField, TorrentHistorySpanField,
    };
    use crate::torrents::query::TorrentPageField;
    use crate::torrents::search_sources::SearchSourceField;
    use crate::torrents::subscription::TorrentChangesField;
    use crate::vpn_providers::VpnServerPageField;
    use crate::webhooks::{WebhookPageField, WebhookRowField};
    use weaver_server_api_core::auth::guards::ScriptRunQuery;
    use weaver_server_api_types::history::types::{HistoryAttributeField, HistoryItemField};
    use weaver_server_api_types::resolve::torrents::{
        SharedTorrentField, SubmitTorrentField, TorrentField, TorrentUnpackingField,
    };
    use weaver_server_api_types::torrents::cross_seed::CrossSeedPageField;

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
            I2pAddressBookNameField,
            I2pAddressBookPageField,
            I2pNameField,
            I2pRouterDetailField,
            I2pRouterSettingsField,
            I2pRouterStatusField,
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
