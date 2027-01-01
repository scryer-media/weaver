// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod context;
pub mod schema;
mod selected_field;

// The areas, each in a crate of its own.
pub use weaver_server_api_network::{
    dns, networking, proxies, servers, smb_discovery, smb_shares, speed_test, vpn_providers,
};
pub use weaver_server_api_queue::{history, jobs, posting};
pub use weaver_server_api_settings::{
    categories, client_import, post_processing, rules, script_runtimes, settings, webhooks,
};
pub use weaver_server_api_system::{auth, backup, system};
pub use weaver_server_api_torrents::{rss, torrents};

// What the app names at the root.
pub use context::{
    SchemaContext, SystemRuntimeContext, WeaverSchema, build_schema, export_schema_sdl,
};
pub use graphql_turbo::SchemaError;
pub use schema::{MutationRoot, QueryRoot, SubscriptionRoot};
pub use weaver_server_api_core::refusal_code;
pub use weaver_server_api_core::release_display::release_display_names;
pub use weaver_server_api_core::scheduled_resume::{
    ScheduledResumeCoordinator, ScheduledResumeError,
};
pub use weaver_server_api_queue::history::types::{HistoryItem, history_item_from_row};
pub use weaver_server_api_queue::jobs::types::queue_item_from_job;
pub use weaver_server_api_system::backup::backup_error_status_code;
pub use weaver_server_api_types::jobs::types::{
    AttentionCode, Attribute, AttributeInput, CLIENT_REQUEST_ID_ATTRIBUTE_KEY, HideRssLinks,
    PRIORITY_ATTRIBUTE_KEY, QueueItem, QueueItemState, QueuePhase, QueuePhaseProgress,
    QueuePostState, QueuePriority, QueueStateFacts, queue_item_state,
    queue_item_state_for_download_accounting,
    queue_item_state_from_job_info_for_download_accounting, submit_metadata,
};
pub use weaver_server_api_types::system::types::PipelineEventGql;
pub use weaver_server_core::ingest::{
    IntakeStep, SubmissionOptions, SubmitNzbError, fetch_nzb_from_url,
    submit_nzb_bytes_with_options,
};
pub use weaver_server_core::operations::{
    BackupService, BackupStatus, CategoryRemapInput, RestoreOptions,
};
pub use weaver_server_core::rss::RssService;
