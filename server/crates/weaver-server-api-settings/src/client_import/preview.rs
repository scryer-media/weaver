// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use graphql_turbo::{Context, Result};
use weaver_server_core::Database;
use weaver_server_core::bandwidth::ScheduleEntry;
use weaver_server_core::post_processing::instances::{
    PostProcessingInstancesQueries, ScriptInstance,
};
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::settings::{SettingsSchedulesQueries, SharedConfig};
use weaver_server_import::{ImportedScript, ScriptTrigger, TlsMode};

use super::home::HomeFolder;
use super::read::{ReadConfig, identity, read_config};
use super::saved_folders::SavedFolders;
use super::schedules::{self, Covered, NamedJobs, SavedParts, ServerIds};
use super::script_names::{ScriptAt, ScriptNames};
use super::types::{
    ClientConfigInput, ClientConfigPreview, ImportCategoryPreview, ImportFolderPreview,
    ImportLimitsPreview, ImportSchedulePreview, ImportScriptPreview, ImportScriptState,
    ImportServerPreview, ImportSkippedCount, ImportTorrentSettingPreview,
};
use weaver_server_api_core::observability::{state_error, with_timed_config_read};
use weaver_server_api_shared::servers::ServerIdentity;
use weaver_server_api_types::post_processing::types::ScriptKindGql;

pub(super) async fn preview(
    ctx: &Context<'_>,
    input: ClientConfigInput,
) -> Result<ClientConfigPreview> {
    let (servers, categories, folders) = with_timed_config_read(
        ctx.data::<SharedConfig>()?,
        "client_import.preview.saved",
        |config| {
            (
                config
                    .servers
                    .iter()
                    .map(|server| (ServerIdentity::of(server), server.id))
                    .collect::<ServerIds>(),
                config
                    .categories
                    .iter()
                    .map(|category| category.name.to_ascii_lowercase())
                    .collect::<HashSet<_>>(),
                SavedFolders::of(config),
            )
        },
    )
    .await;
    let db = ctx.data::<Database>()?.clone();
    read_config(HomeFolder::of_request(ctx), input, move |mut read| {
        folders.mark(&db, &mut read.folders)?;
        let jobs = Jobs::read(&db, &mut read)?;
        let entries: Vec<ScheduleEntry> = if read.schedules.is_empty() {
            Vec::new()
        } else {
            db.list_schedules().map_err(state_error)?
        };
        let schedules = schedules::rows(
            &read.schedules,
            &read.server_identities,
            &SavedParts {
                servers: &servers,
                schedules: &entries,
                jobs: &jobs.saved,
            },
            |script| jobs.at(script),
        );
        let scripts = jobs.rows(&read.scripts);
        Ok(rows(read, schedules, scripts, &servers, &categories))
    })
    .await
}

fn rows(
    read: ReadConfig,
    schedules: Vec<ImportSchedulePreview>,
    scripts: Vec<ImportScriptPreview>,
    servers: &ServerIds,
    categories: &HashSet<String>,
) -> ClientConfigPreview {
    ClientConfigPreview {
        client: read.client.into(),
        servers: read
            .servers
            .into_iter()
            .map(|server| ImportServerPreview {
                already_saved: servers.contains_key(&identity(&server)),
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
                mapped_path: folder.at.mapped,
                state: folder.at.state,
            })
            .collect(),
        categories: read
            .categories
            .into_iter()
            .map(|category| {
                let folder_state = category.folder.as_ref().map(|folder| folder.state);
                let (folder, mapped_folder) = category
                    .folder
                    .map_or((None, None), |folder| (Some(folder.path), folder.mapped));
                ImportCategoryPreview {
                    already_saved: categories.contains(&category.name.to_ascii_lowercase()),
                    name: category.name,
                    folder,
                    mapped_folder,
                    folder_state,
                }
            })
            .collect(),
        limits: ImportLimitsPreview {
            download_bytes_per_second: read.limits.download,
            upload_bytes_per_second: read.limits.upload,
        },
        schedules,
        scripts,
        torrent_settings: read
            .torrent
            .iter()
            .map(|change| ImportTorrentSettingPreview {
                setting: change.setting(),
                value: change.display(),
                mapped_path: change.mapped_path().map(str::to_owned),
            })
            .collect(),
        skipped: read
            .skipped
            .into_iter()
            .map(|(reason, count)| ImportSkippedCount { reason, count })
            .collect(),
    }
}

// The script jobs there are, and what each script is in the scripts folder: the config's
// own when it is one to save, as saving the folders makes it Weaver's, and
// Weaver's otherwise.
#[derive(Default)]
struct Jobs {
    saved: Vec<ScriptInstance>,
    scripts: HashMap<String, ScriptAt>,
}

impl Jobs {
    // Every script a schedule runs is one of the config's scripts.
    fn read(db: &Database, read: &mut ReadConfig) -> Result<Self> {
        if read.scripts.is_empty() {
            return Ok(Self::default());
        }
        let folder = match read.scripts_folder() {
            Some(folder) => PathBuf::from(folder),
            None => db.post_processing_script_directory().map_err(state_error)?,
        };
        let names =
            ScriptNames::resolve(read.client, &folder, &mut read.scripts, &mut read.schedules);
        Ok(Self {
            saved: db.script_instances().map_err(state_error)?,
            scripts: read
                .scripts
                .iter()
                .map(|script| {
                    let at = names.look(&folder, &script.file_name);
                    (script.file_name.clone(), at)
                })
                .collect(),
        })
    }

    fn at(&self, script: &str) -> ScriptAt {
        self.scripts
            .get(script)
            .copied()
            .unwrap_or(ScriptAt::Missing)
    }

    fn rows(&self, scripts: &[ImportedScript]) -> Vec<ImportScriptPreview> {
        let named = NamedJobs::of(&self.saved);
        scripts
            .iter()
            .map(|script| ImportScriptPreview {
                file_name: script.file_name.clone(),
                triggers: if script.triggers.is_empty() {
                    vec![ScriptKindGql::PostProcessing]
                } else {
                    script.triggers.iter().copied().map(kind).collect()
                },
                option_count: script.options.len() as u32,
                state: match named.cover(script) {
                    Covered::Whole => ImportScriptState::AlreadyAdded,
                    Covered::No | Covered::Schedule => self.at(&script.file_name).into(),
                },
            })
            .collect()
    }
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
