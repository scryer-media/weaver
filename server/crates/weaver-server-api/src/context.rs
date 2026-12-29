// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::{Arc, RwLock};
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;

use graphql_turbo::extensions::{Extension, ExtensionContext, ExtensionFactory, NextValidation};
use graphql_turbo::{
    BoxFuture, ErrorCode, IntWidth, Schema, SchemaBuilder, SchemaError, ServerError,
    ValidationResult,
};
use weaver_nntp::pool::NntpPool;
use weaver_server_core::Database;
use weaver_server_core::auth::ApiKeyCache;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::watch_folder::WatchFolderService;

use crate::auth::LoginAuthCache;
use crate::auth::guards::ScriptRunOperations;
use crate::jobs::replay::QueueEventReplay;
use crate::jobs::staging::StagedUploadManager;
use crate::rss::RssService;
use crate::schema::{MutationRoot, QueryRoot, SubscriptionRoot};

pub type WeaverSchema = Schema<QueryRoot, MutationRoot, SubscriptionRoot>;
pub const GRAPHQL_MAX_COMPLEXITY: usize = 512;
pub const GRAPHQL_MAX_DEPTH: usize = 16;

// What one request may take, as released. The library's own defaults are lower
// and would refuse requests that Weaver answers.
const GRAPHQL_MAX_SELECTIONS: usize = 250_000;
const GRAPHQL_MAX_INPUT_VALUES: usize = 10_000_000;
const GRAPHQL_MAX_EXECUTION_ERRORS: usize = 100_000;
const GRAPHQL_MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone)]
pub struct SystemRuntimeContext {
    pub profile: Arc<RwLock<weaver_server_core::runtime::system_profile::SystemProfile>>,
    pub started_at: std::time::Instant,
}

// The released answer for a document the schema refuses is a message with no
// code, and released Scryer clients tell an older schema by that. Every other
// code is sent as it is.
struct UncodedRefusedDocuments;

impl ExtensionFactory for UncodedRefusedDocuments {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Self)
    }
}

impl Extension for UncodedRefusedDocuments {
    fn validation<'a>(
        &'a self,
        ctx: &'a ExtensionContext<'_>,
        next: NextValidation<'a>,
    ) -> BoxFuture<'a, Result<ValidationResult, Vec<ServerError>>> {
        Box::pin(async move {
            next.run(ctx).await.map_err(|mut errors| {
                for error in &mut errors {
                    if matches!(error.code, Some(ErrorCode::ValidationFailed)) {
                        error.code = None;
                    }
                }
                errors
            })
        })
    }

    // So no field pays for a hook that does nothing.
    fn has_resolve(&self) -> bool {
        false
    }
}

pub fn apply_graphql_query_guards<Query, Mutation, Subscription>(
    builder: SchemaBuilder<Query, Mutation, Subscription>,
) -> SchemaBuilder<Query, Mutation, Subscription> {
    // An `Int` holds 64 bits: byte counts and ids are released as `Int`.
    let builder = builder
        .int_width(IntWidth::Bits64)
        .extension(UncodedRefusedDocuments)
        .extension(ScriptRunOperations)
        .limit_complexity(GRAPHQL_MAX_COMPLEXITY)
        .limit_depth(GRAPHQL_MAX_DEPTH)
        .limit_selections(GRAPHQL_MAX_SELECTIONS)
        // What a document holds was bounded only as the values it brings.
        .limit_document_items(GRAPHQL_MAX_INPUT_VALUES)
        .limit_input_values(GRAPHQL_MAX_INPUT_VALUES)
        .limit_execution_errors(GRAPHQL_MAX_EXECUTION_ERRORS)
        .limit_response_bytes(GRAPHQL_MAX_RESPONSE_BYTES);

    if std::env::var("WEAVER_E2E_MODE").as_deref() == Ok("1") {
        builder
    } else {
        builder.disable_introspection()
    }
}

pub struct SchemaContext {
    pub handle: weaver_server_core::SchedulerHandle,
    // The queue the handle drives, read in place by paged and single-job
    // answers so they never copy the whole queue.
    pub pipeline_state: weaver_server_core::SharedPipelineState,
    pub scheduled_resume: crate::ScheduledResumeCoordinator,
    pub config: SharedConfig,
    pub db: Database,
    pub server_transfer_policy:
        Arc<weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry>,
    pub auth_cache: LoginAuthCache,
    pub api_key_cache: ApiKeyCache,
    pub appearance: crate::settings::appearance::AppearanceStore,
    // The confirmations the operator asked not to be shown again.
    pub dismissed_confirmations: crate::settings::confirmations::DismissedConfirmations,
    // The security settings the process actually started with, so resolvers
    // can report the running bind address rather than re-deriving it.
    pub security: weaver_server_core::security::RuntimeSecurityConfig,
    pub rss: RssService,
    pub watch_folder: WatchFolderService,
    pub update_check: weaver_server_core::update_check::UpdateCheckService,
    pub application_upgrade: weaver_server_core::application_upgrade::ApplicationUpgradeService,
    pub schedules: weaver_server_core::bandwidth::schedule::SharedSchedules,
    pub log_buffer: weaver_server_core::runtime::log_buffer::LogRingBuffer,
    pub system_runtime: SystemRuntimeContext,
    // Live NNTP pool for per-server health metrics. `None` in contexts without a pool (tests).
    pub nntp_pool: Option<Arc<NntpPool>>,
    // Whether to spawn the background history-delete worker. Always `true` in
    // production; tests that assert on a freshly-seeded QUEUED delete operation
    // set this `false` so the worker cannot claim the operation out from under
    // the assertion. The `HistoryDeleteManager` is still wired into the schema
    // so on-demand delete mutations work regardless.
    pub spawn_history_delete_worker: bool,
    // Production passes the pipeline-owned executor so automatic runs and API
    // reruns share concurrency and cancellation state.
    pub post_processing_executor:
        Option<weaver_server_core::post_processing::executor::PostProcessingExecutor>,
    // The torrent client, when the server started with torrents on.
    pub torrents: Option<weaver_server_core::torrents::service::TorrentService>,
    // Whether this run of the server has torrents at all, as the app read
    // it once at start. Unavailable, `torrents` is `None`.
    pub torrent_availability: weaver_server_core::torrents::TorrentAvailability,
    // The data-used-per-day recorder, for when each server entered its state.
    // `None` where nothing records (tests).
    pub usage_recorder: Option<Arc<weaver_server_core::operations::UsageRecorder>>,
    // Linked VPN provider accounts. `None` where no account can be linked
    // (tests).
    pub vpn_accounts: Option<weaver_server_core::vpn_accounts::VpnAccountsService>,
    // The toolchains Weaver installs for scripts. `None` where there are none
    // (tests).
    pub script_runtimes: Option<weaver_server_core::script_runtimes::ScriptRuntimes>,
    // The posting service, built whether posting is on or off; `None` where
    // there is none (tests). Off, it reads one `EXISTS` and runs nothing.
    pub posting: Option<weaver_server_core::posting::PostingService>,
    // The torrent creation service; `None` where there is none (tests).
    pub torrent_create: Option<weaver_server_core::torrent_create::TorrentCreateService>,
    // The operator's rules; `None` where there are none (tests).
    pub rules: Option<Arc<weaver_server_rules_jobs::Rules>>,
    // Signing in with an OpenID Connect provider; `None` where there is none
    // (tests).
    pub oidc_sign_in: Option<weaver_server_core::auth::oidc_sign_in::OidcSignIn>,
    // The webhooks, sent for as long as this is held. `None` where none are
    // (tests).
    pub webhooks: Option<Arc<crate::webhooks::WebhookService>>,
}

// Render the GraphQL SDL for the public API without constructing any runtime
// state. The release gate exports this into `api/graphql/schema.graphql` and
// diffs it against the previous release, so it must stay free of database,
// scheduler, or network dependencies. It takes the query guards that
// [`build_schema`] takes, whose width of `Int` the check of the schema's
// defaults goes by.
pub fn export_schema_sdl() -> Result<String, SchemaError> {
    let sdl = apply_graphql_query_guards(Schema::build(
        QueryRoot::default(),
        MutationRoot::default(),
        SubscriptionRoot::default(),
    ))
    .finish()?
    .sdl();
    let had_trailing_newline = sdl.ends_with('\n');
    let mut normalized = sdl
        .lines()
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .join("\n");
    if had_trailing_newline {
        normalized.push('\n');
    }
    Ok(normalized)
}

pub fn build_schema(context: SchemaContext) -> Result<WeaverSchema, SchemaError> {
    let backup = crate::BackupService::new(
        context.handle.clone(),
        context.config.clone(),
        context.db.clone(),
        context.rss.clone(),
        std::path::PathBuf::new(),
    );
    build_schema_with_backup(context, backup)
}

pub fn build_schema_with_backup(
    context: SchemaContext,
    backup: crate::BackupService,
) -> Result<WeaverSchema, SchemaError> {
    let replay = QueueEventReplay::default();
    replay.spawn_producer(context.handle.clone(), context.config.clone());
    let history_delete_manager = crate::history::delete_ops::HistoryDeleteManager::new(
        context.db.clone(),
        context.handle.clone(),
        replay.clone(),
    );
    if context.spawn_history_delete_worker {
        history_delete_manager.spawn_worker();
    }

    let staged_upload_manager = StagedUploadManager::new();
    staged_upload_manager.spawn_cleanup_worker();
    let post_processing_executor = context.post_processing_executor.clone().unwrap_or_else(|| {
        // Only reached in tests: production hands over the pipeline's executor.
        let data_dir = context
            .config
            .try_read()
            .map_or_default(|config| std::path::PathBuf::from(&config.data_dir));
        let script_directory = context
            .db
            .initialize_post_processing_script_directory(&data_dir, None)
            .unwrap_or_else(|_| data_dir.join("scripts"));
        weaver_server_core::post_processing::executor::PostProcessingExecutor::new(
            context.db.clone(),
            script_directory,
        )
    });

    let speed_test = weaver_server_core::speed_test::SpeedTestService::for_handle(
        &context.handle,
        context.config.clone(),
        context.db.clone(),
        context.security.rss_allow_private_network,
    );
    speed_test.set_torrent_availability(context.torrent_availability);
    if let Some(torrents) = &context.torrents {
        speed_test.use_torrents(torrents.clone());
    }
    let schema = apply_graphql_query_guards(Schema::build(
        QueryRoot::default(),
        MutationRoot::default(),
        SubscriptionRoot::default(),
    ))
    .data(backup)
    .data(context.handle)
    .data(context.pipeline_state)
    .data(context.scheduled_resume)
    .data(context.config)
    .data(context.appearance)
    .data(context.dismissed_confirmations)
    .data(context.db)
    .data(context.server_transfer_policy)
    .data(context.auth_cache)
    .data(context.api_key_cache)
    .data(context.security)
    .data(context.rss)
    .data(context.watch_folder)
    .data(context.update_check)
    .data(context.application_upgrade)
    .data(context.schedules)
    .data(context.log_buffer)
    .data(context.system_runtime)
    .data(context.nntp_pool)
    .data(context.usage_recorder)
    .data(context.vpn_accounts)
    .data(context.script_runtimes)
    .data(weaver_server_core::auth::oauth_server::OauthServer::default())
    .data(context.torrent_availability)
    .data(weaver_server_core::auth::OneTimeCodes::default())
    .data(weaver_server_core::auth::Passkeys::default())
    .data(replay)
    .data(history_delete_manager)
    .data(staged_upload_manager)
    .data(speed_test)
    .data(weaver_server_core::auth::pairing::PairingService::default())
    .data(crate::smb_discovery::SearchSlot::default())
    .data(crate::proxies::I2pSitePasses::default());
    let mut schema = schema.data(post_processing_executor);
    if let Some(torrents) = context.torrents {
        schema = schema.data(torrents);
    }
    if let Some(posting) = context.posting {
        schema = schema.data(posting.activity()).data(posting);
    }
    if let Some(torrent_create) = context.torrent_create {
        schema = schema.data(torrent_create);
    }
    if let Some(rules) = context.rules {
        schema = schema.data(rules);
    }
    if let Some(oidc_sign_in) = context.oidc_sign_in {
        schema = schema.data(oidc_sign_in);
    }
    if let Some(webhooks) = context.webhooks {
        schema = schema.data(webhooks);
    }
    schema.finish()
}
