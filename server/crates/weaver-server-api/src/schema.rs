// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::time::Duration;

use graphql_turbo::{
    Context, MergedObject, MergedSubscription, Object, Result, SimpleObject, Subscription,
};
use tokio_stream::{Stream, StreamExt};

use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::runtime::log_buffer::LogRingBuffer;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{Database, JobHistoryRow, JobInfo, SchedulerHandle};

use crate::auth::types::ApiKey;
use crate::auth::{AdminGuard, ControlGuard, ReadGuard, graphql_error};
use crate::categories::types::Category;
use crate::history::timeline::build_job_timeline;
use crate::history::types::history_item_from_row;
use crate::history::types::{
    HistoryCategoryCount, HistoryItem, HistoryPage, HistoryPageCounts, HistoryPageInput,
    HistoryProtocolCount, HistorySortDirection, HistorySortField, HistoryStatusFilter,
    JobDetailSnapshot, JobEvent, JobTimeline,
};
use crate::jobs::types::{
    GlobalQueueState, Job, JobOutputFile, JobOutputResult, JobStatusGql, QueueEvent,
    QueueFilterInput, QueueItem, QueueItemState, QueuePage, QueuePageInput, QueueSnapshot,
    QueueSummary,
};
use crate::jobs::types::{
    decode_event_cursor, decode_offset_cursor, global_queue_state, metrics_from_snapshot,
    queue_item_from_job, queue_summary,
};
use crate::post_processing::types::*;
use crate::rss::types::{RssFeed, RssSeenItem};
use crate::servers::types::Server;
use crate::settings::types::GeneralSettings;
use crate::system::types::{
    DirectoryBrowseResult, DiskUsage, MetricsHistoryResult, ServerHealth, ServiceLogsPayload,
    SystemMetricsSnapshot, SystemStatus, UpdateStatus,
};
use crate::system::types::{DownloadBlock, Metrics, PipelineEventGql};

#[derive(Debug, Clone, SimpleObject)]
pub struct JobsSnapshot {
    pub jobs: Vec<Job>,
    pub metrics: Metrics,
    pub is_paused: bool,
    pub download_block: DownloadBlock,
}

#[derive(Default, MergedObject)]
pub struct QueryRoot(
    crate::backup::BackupQuery,
    crate::dns::DnsQuery,
    crate::networking::NetworkingQuery,
    crate::proxies::ProxiesQuery,
    crate::speed_test::SpeedTestQuery,
    auth_query::AuthQuery,
    categories_query::CategoriesQuery,
    history_query::HistoryQuery,
    jobs_query::JobsQuery,
    post_processing_query::PostProcessingQuery,
    rss_query::RssQuery,
    servers_query::ServersQuery,
    settings_query::SettingsQuery,
    system_query::SystemQuery,
    crate::torrents::TorrentsQuery,
    crate::torrents::CrossSeedSearchSourcesQuery,
    crate::torrents::CrossSeedControlsQuery,
    crate::webhooks::WebhooksQuery,
    crate::posting::PostingQuery,
    crate::tags::TagsQuery,
    crate::vpn_providers::VpnProvidersQuery,
    rules_query::RulesQuery,
    crate::script_runtimes::ScriptRuntimesQuery,
    crate::smb_shares::SmbSharesQuery,
    crate::smb_discovery::SmbDiscoveryQuery,
);

#[derive(Default, MergedObject)]
pub struct MutationRoot(ConnectivityMutations, ApplicationMutations);

// Balance the merged tree so adding domains does not exceed downstream
// crates' default compiler recursion limit when laying out resolver futures.
#[derive(Default, MergedObject)]
struct ConnectivityMutations(
    crate::dns::DnsMutation,
    crate::networking::NetworkingMutation,
    crate::proxies::ProxiesMutation,
    crate::speed_test::SpeedTestMutation,
    auth_mutation::AuthMutation,
    rss_mutation::RssMutation,
    servers_mutation::ServersMutation,
    crate::posting::PostingMutation,
    crate::tags::TagsMutation,
    crate::vpn_providers::VpnProvidersMutation,
    crate::smb_shares::SmbSharesMutation,
    crate::smb_discovery::SmbDiscoveryMutation,
);

#[derive(Default, MergedObject)]
struct ApplicationMutations(
    crate::backup::BackupMutation,
    categories_mutation::CategoriesMutation,
    crate::client_import::ClientImportMutation,
    jobs_mutation::JobsMutation,
    post_processing_mutation::PostProcessingMutation,
    settings_mutation::SettingsMutation,
    system_mutation::SystemMutation,
    crate::torrents::TorrentsMutation,
    crate::torrents::CrossSeedSearchSourcesMutation,
    crate::torrents::CrossSeedControlsMutation,
    rules_mutation::RulesMutation,
    crate::script_runtimes::ScriptRuntimesMutation,
    crate::webhooks::WebhooksMutation,
);

#[derive(Default, MergedSubscription)]
pub struct SubscriptionRoot(
    crate::networking::NetworkingSubscription,
    crate::proxies::I2pSubscription,
    history_subscription::HistorySubscription,
    jobs_subscription::JobsSubscription,
    system_subscription::SystemSubscription,
    crate::torrents::TorrentsSubscription,
);

#[path = "auth/query.rs"]
pub mod auth_query;

#[path = "categories/query.rs"]
pub mod categories_query;

#[path = "history/query.rs"]
pub mod history_query;

#[path = "jobs/query.rs"]
pub mod jobs_query;

#[path = "post_processing/query.rs"]
pub mod post_processing_query;

#[path = "rss/query.rs"]
pub mod rss_query;

#[path = "rules/query.rs"]
pub mod rules_query;

#[path = "servers/query.rs"]
pub mod servers_query;

#[path = "settings/query.rs"]
pub mod settings_query;

#[path = "system/query.rs"]
pub mod system_query;

#[path = "auth/mutation.rs"]
pub mod auth_mutation;

#[path = "categories/mutation.rs"]
pub mod categories_mutation;

#[path = "jobs/mutation.rs"]
pub mod jobs_mutation;

#[path = "post_processing/mutation.rs"]
pub mod post_processing_mutation;

#[path = "rss/mutation.rs"]
pub mod rss_mutation;

#[path = "rules/mutation.rs"]
pub mod rules_mutation;

#[path = "servers/mutation.rs"]
pub mod servers_mutation;

#[path = "settings/mutation.rs"]
pub mod settings_mutation;

#[path = "system/mutation.rs"]
pub mod system_mutation;

#[path = "history/subscription.rs"]
pub mod history_subscription;

#[path = "jobs/subscription.rs"]
pub mod jobs_subscription;

#[path = "system/subscription.rs"]
pub mod system_subscription;
