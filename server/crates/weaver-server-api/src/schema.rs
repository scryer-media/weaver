// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{MergedObject, MergedSubscription};

#[derive(Default, MergedObject)]
pub struct QueryRoot(
    weaver_server_api_system::backup::BackupQuery,
    weaver_server_api_network::dns::DnsQuery,
    weaver_server_api_network::networking::NetworkingQuery,
    weaver_server_api_network::proxies::ProxiesQuery,
    weaver_server_api_network::speed_test::SpeedTestQuery,
    weaver_server_api_system::auth::query::AuthQuery,
    weaver_server_api_settings::categories::query::CategoriesQuery,
    weaver_server_api_queue::history::query::HistoryQuery,
    weaver_server_api_queue::jobs::query::JobsQuery,
    weaver_server_api_settings::post_processing::query::PostProcessingQuery,
    weaver_server_api_torrents::rss::query::RssQuery,
    weaver_server_api_network::servers::query::ServersQuery,
    weaver_server_api_settings::settings::query::SettingsQuery,
    weaver_server_api_system::system::query::SystemQuery,
    weaver_server_api_torrents::torrents::TorrentsQuery,
    weaver_server_api_torrents::torrents::CrossSeedSearchSourcesQuery,
    weaver_server_api_torrents::torrents::CrossSeedControlsQuery,
    weaver_server_api_settings::webhooks::WebhooksQuery,
    weaver_server_api_queue::posting::PostingQuery,
    weaver_server_api_shared::tags::TagsQuery,
    weaver_server_api_network::vpn_providers::VpnProvidersQuery,
    weaver_server_api_settings::rules::query::RulesQuery,
    weaver_server_api_settings::script_runtimes::ScriptRuntimesQuery,
    weaver_server_api_network::smb_shares::SmbSharesQuery,
    weaver_server_api_network::smb_discovery::SmbDiscoveryQuery,
);

#[derive(Default, MergedObject)]
pub struct MutationRoot(ConnectivityMutations, ApplicationMutations);

// Balance the merged tree so adding domains does not exceed downstream
// crates' default compiler recursion limit when laying out resolver futures.
#[derive(Default, MergedObject)]
struct ConnectivityMutations(
    weaver_server_api_network::dns::DnsMutation,
    weaver_server_api_network::networking::NetworkingMutation,
    weaver_server_api_network::proxies::ProxiesMutation,
    weaver_server_api_network::speed_test::SpeedTestMutation,
    weaver_server_api_system::auth::mutation::AuthMutation,
    weaver_server_api_torrents::rss::mutation::RssMutation,
    weaver_server_api_network::servers::mutation::ServersMutation,
    weaver_server_api_queue::posting::PostingMutation,
    weaver_server_api_shared::tags::TagsMutation,
    weaver_server_api_network::vpn_providers::VpnProvidersMutation,
    weaver_server_api_network::smb_shares::SmbSharesMutation,
    weaver_server_api_network::smb_discovery::SmbDiscoveryMutation,
);

#[derive(Default, MergedObject)]
struct ApplicationMutations(
    weaver_server_api_system::backup::BackupMutation,
    weaver_server_api_settings::categories::mutation::CategoriesMutation,
    weaver_server_api_settings::client_import::ClientImportMutation,
    weaver_server_api_queue::jobs::mutation::JobsMutation,
    weaver_server_api_settings::post_processing::mutation::PostProcessingMutation,
    weaver_server_api_settings::settings::mutation::SettingsMutation,
    weaver_server_api_system::system::mutation::SystemMutation,
    weaver_server_api_torrents::torrents::TorrentsMutation,
    weaver_server_api_torrents::torrents::CrossSeedSearchSourcesMutation,
    weaver_server_api_torrents::torrents::CrossSeedControlsMutation,
    weaver_server_api_settings::rules::mutation::RulesMutation,
    weaver_server_api_settings::script_runtimes::ScriptRuntimesMutation,
    weaver_server_api_settings::webhooks::WebhooksMutation,
);

#[derive(Default, MergedSubscription)]
pub struct SubscriptionRoot(
    weaver_server_api_network::networking::NetworkingSubscription,
    weaver_server_api_network::proxies::I2pSubscription,
    weaver_server_api_queue::history::subscription::HistorySubscription,
    weaver_server_api_queue::jobs::subscription::JobsSubscription,
    weaver_server_api_system::system::subscription::SystemSubscription,
    weaver_server_api_torrents::torrents::TorrentsSubscription,
);
