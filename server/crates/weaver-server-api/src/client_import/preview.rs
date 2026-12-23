// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;
use std::path::PathBuf;

use async_graphql::{Context, Result};
use weaver_server_core::Database;
use weaver_server_core::post_processing::instances::PostProcessingInstancesQueries;
use weaver_server_core::post_processing::listing::list_scripts;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::settings::SharedConfig;
use weaver_server_import::{ScriptTrigger, TlsMode};

use super::read::{ReadConfig, read_config};
use super::types::{
    ClientConfigInput, ClientConfigPreview, ImportCategoryPreview, ImportFolderPreview,
    ImportLimitsPreview, ImportScriptPreview, ImportScriptState, ImportServerPreview,
    ImportSkippedCount, ImportTorrentSettingPreview,
};
use crate::observability::{state_error, with_timed_config_read};
use crate::post_processing::types::ScriptKindGql;
use crate::schema::servers_mutation::ServerIdentity;

pub(super) async fn preview(
    ctx: &Context<'_>,
    input: ClientConfigInput,
) -> Result<ClientConfigPreview> {
    let (servers, categories) = with_timed_config_read(
        ctx.data::<SharedConfig>()?,
        "client_import.preview.saved",
        |config| {
            (
                config
                    .servers
                    .iter()
                    .map(ServerIdentity::of)
                    .collect::<HashSet<_>>(),
                config
                    .categories
                    .iter()
                    .map(|category| category.name.to_ascii_lowercase())
                    .collect::<HashSet<_>>(),
            )
        },
    )
    .await;
    let db = ctx.data::<Database>()?.clone();
    read_config(input, move |read| {
        let scripts = scripts(&db, &read)?;
        Ok(rows(read, scripts, &servers, &categories))
    })
    .await
}

fn rows(
    read: ReadConfig,
    scripts: Vec<ImportScriptPreview>,
    servers: &HashSet<ServerIdentity>,
    categories: &HashSet<String>,
) -> ClientConfigPreview {
    ClientConfigPreview {
        client: read.client.into(),
        servers: read
            .servers
            .into_iter()
            .map(|server| ImportServerPreview {
                already_saved: servers.contains(&ServerIdentity::new(
                    &server.host,
                    server.port,
                    server.user_name.as_deref(),
                )),
                display_name: server.display_name,
                host: server.host,
                port: server.port,
                tls: match server.tls {
                    TlsMode::Off => false,
                    TlsMode::On(_) => true,
                },
                user_name: server.user_name,
                has_password: server.password.is_some(),
                connections: server.connections,
                enabled: server.enabled,
            })
            .collect(),
        folders: read
            .folders
            .into_iter()
            .map(|folder| ImportFolderPreview {
                kind: folder.kind,
                path: folder.at.path,
                state: folder.at.state,
            })
            .collect(),
        categories: read
            .categories
            .into_iter()
            .map(|category| {
                let (folder, folder_state) = category
                    .folder
                    .map(|folder| (folder.path, folder.state))
                    .unzip();
                ImportCategoryPreview {
                    already_saved: categories.contains(&category.name.to_ascii_lowercase()),
                    name: category.name,
                    folder,
                    folder_state,
                }
            })
            .collect(),
        limits: ImportLimitsPreview {
            download_bytes_per_second: read.limits.download,
            upload_bytes_per_second: read.limits.upload,
        },
        scripts,
        torrent_settings: read
            .torrent
            .iter()
            .map(|change| ImportTorrentSettingPreview {
                setting: change.setting(),
                value: change.display(),
            })
            .collect(),
        skipped: read
            .skipped
            .into_iter()
            .map(|(reason, count)| ImportSkippedCount { reason, count })
            .collect(),
    }
}

// Each script beside what is in the scripts folder: the config's own when it
// is here, as saving the folders makes it Weaver's, and Weaver's otherwise.
fn scripts(db: &Database, read: &ReadConfig) -> Result<Vec<ImportScriptPreview>> {
    if read.scripts.is_empty() {
        return Ok(Vec::new());
    }
    let jobs: HashSet<String> = db
        .script_instances()
        .map_err(state_error)?
        .into_iter()
        .map(|job| job.name)
        .collect();
    let folder = match read.scripts_folder() {
        Some(folder) => PathBuf::from(folder),
        None => db.post_processing_script_directory().map_err(state_error)?,
    };
    // A folder that cannot be read has no script to offer.
    let there: HashSet<String> = list_scripts(&folder)
        .map(|listing| {
            listing
                .scripts
                .into_iter()
                .map(|script| script.name.to_string())
                .collect()
        })
        .unwrap_or_default();
    Ok(read
        .scripts
        .iter()
        .map(|script| ImportScriptPreview {
            file_name: script.file_name.clone(),
            triggers: if script.triggers.is_empty() {
                vec![ScriptKindGql::PostProcessing]
            } else {
                script.triggers.iter().copied().map(kind).collect()
            },
            option_count: script.options.len() as u32,
            state: if jobs.contains(&script.file_name) {
                ImportScriptState::AlreadyAdded
            } else if there.contains(&script.file_name) {
                ImportScriptState::Found
            } else {
                ImportScriptState::Missing
            },
        })
        .collect())
}

// The kind of script Weaver runs at the same moment.
fn kind(trigger: ScriptTrigger) -> ScriptKindGql {
    match trigger {
        ScriptTrigger::PostProcessing => ScriptKindGql::PostProcessing,
        ScriptTrigger::Queue | ScriptTrigger::TorrentAdded | ScriptTrigger::TorrentFinished => {
            ScriptKindGql::Queue
        }
        ScriptTrigger::Scan => ScriptKindGql::Scan,
        ScriptTrigger::Scheduler => ScriptKindGql::Scheduler,
        ScriptTrigger::Feed => ScriptKindGql::Feed,
    }
}
