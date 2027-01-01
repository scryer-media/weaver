// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use base64::Engine as _;
use graphql_turbo::Result;
use weaver_server_core::settings::TorrentLimit;
use weaver_server_disk::store::{Disk, Location};
use weaver_server_import::path_map::{PathMap, PathPair, SourcePath, root_of};
use weaver_server_import::{
    CategoryPriority, CategoryScripts, CertificateCheck, EncryptionMode, ImportInput, ImportPlan,
    ImportedCategory, ImportedFolders, ImportedLimits, ImportedSchedule, ImportedScheduleAction,
    ImportedScript, ImportedServer, Limit, LimitAction, LimitMatch, ListenPort, MAX_INPUT_BYTES,
    SourceClient, TlsMode, TorrentSettings,
};

use super::errors::ClientConfigError;
use super::home::{FolderRoots, HomeFolder};
use super::script_names::ScriptNames;
use super::types::{
    ClientConfigInput, ImportFolderKind, ImportFolderState, ImportSkipReason, ImportTorrentSetting,
    InvalidReason,
};
use weaver_server_api_core::observability::spawn_blocking_with;
use weaver_server_api_shared::servers::ServerIdentity;

/// Most scripts folders of one config looked at.
const MAX_SCRIPT_FOLDERS: usize = 32;

/// A config with each of its folders looked up on this server, and what
/// Weaver has no setting for counted out.
pub(super) struct ReadConfig {
    pub client: SourceClient,
    pub servers: Vec<ImportedServer>,
    /// Whom each of the config's servers is, in the same order.
    pub server_identities: Vec<ServerIdentity>,
    pub folders: Vec<ConfigFolder>,
    pub categories: Vec<ConfigCategory>,
    pub limits: ImportedLimits,
    pub schedules: Vec<ImportedSchedule>,
    pub scripts: Vec<ImportedScript>,
    /// Set once the scripts and schedules have the names of the scripts folder.
    pub script_names: Option<ScriptNames>,
    pub torrent: Vec<TorrentChange>,
    pub skipped: BTreeMap<ImportSkipReason, u32>,
}

pub(super) struct ConfigFolder {
    pub kind: ImportFolderKind,
    pub at: FolderAt,
}

pub(super) struct FolderAt {
    /// As the config has it, completed.
    pub path: String,
    /// Where the path map puts it on this server, when a pair is for it.
    pub mapped: Option<String>,
    pub state: ImportFolderState,
}

impl FolderAt {
    /// The path on this server: the one looked for, and saved.
    pub(super) fn here(&self) -> &str {
        self.mapped.as_deref().unwrap_or(&self.path)
    }

    pub(super) fn into_here(self) -> String {
        self.mapped.unwrap_or(self.path)
    }
}

pub(super) struct ConfigCategory {
    pub name: String,
    pub folder: Option<FolderAt>,
}

/// One torrent setting of the config, as Weaver takes it.
pub(super) enum TorrentChange {
    ListenPort(u16),
    RatioLimit(Limit<f64>),
    SeedingMinutesLimit(Limit<u32>),
    InactiveSeedingMinutesLimit(Limit<u32>),
    LimitAction(LimitAction),
    LimitMatch(LimitMatch),
    TempPath(FolderAt),
    MaxConnections(TorrentLimit),
    MaxUploads(TorrentLimit),
    Dht(bool),
    Pex(bool),
    Lsd(bool),
    Encryption(EncryptionMode),
}

impl TorrentChange {
    pub(super) const fn setting(&self) -> ImportTorrentSetting {
        match self {
            Self::ListenPort(_) => ImportTorrentSetting::ListenPort,
            Self::RatioLimit(_) => ImportTorrentSetting::RatioLimit,
            Self::SeedingMinutesLimit(_) => ImportTorrentSetting::SeedingMinutesLimit,
            Self::InactiveSeedingMinutesLimit(_) => {
                ImportTorrentSetting::InactiveSeedingMinutesLimit
            }
            Self::LimitAction(_) => ImportTorrentSetting::LimitAction,
            Self::LimitMatch(_) => ImportTorrentSetting::LimitMatch,
            Self::TempPath(_) => ImportTorrentSetting::TempPath,
            Self::MaxConnections(_) => ImportTorrentSetting::MaxConnections,
            Self::MaxUploads(_) => ImportTorrentSetting::MaxUploads,
            Self::Dht(_) => ImportTorrentSetting::Dht,
            Self::Pex(_) => ImportTorrentSetting::Pex,
            Self::Lsd(_) => ImportTorrentSetting::Lsd,
            Self::Encryption(_) => ImportTorrentSetting::Encryption,
        }
    }

    /// Where the path map puts the folder of a setting that is one.
    pub(super) fn mapped_path(&self) -> Option<&str> {
        match self {
            Self::TempPath(folder) => folder.mapped.as_deref(),
            Self::ListenPort(_)
            | Self::RatioLimit(_)
            | Self::SeedingMinutesLimit(_)
            | Self::InactiveSeedingMinutesLimit(_)
            | Self::LimitAction(_)
            | Self::LimitMatch(_)
            | Self::MaxConnections(_)
            | Self::MaxUploads(_)
            | Self::Dht(_)
            | Self::Pex(_)
            | Self::Lsd(_)
            | Self::Encryption(_) => None,
        }
    }

    /// The value for display.
    pub(super) fn display(&self) -> String {
        match self {
            Self::ListenPort(port) => port.to_string(),
            Self::RatioLimit(limit) => display_limit(limit),
            Self::SeedingMinutesLimit(limit) | Self::InactiveSeedingMinutesLimit(limit) => {
                display_limit(limit)
            }
            Self::LimitAction(action) => match action {
                LimitAction::Stop => "stop",
                LimitAction::Remove => "remove",
                LimitAction::RemoveWithContent => "remove with files",
                LimitAction::SuperSeed => "super seed",
            }
            .to_owned(),
            Self::LimitMatch(limits) => match limits {
                LimitMatch::Any => "any",
                LimitMatch::All => "all",
            }
            .to_owned(),
            Self::TempPath(folder) => folder.path.clone(),
            Self::MaxConnections(limit) | Self::MaxUploads(limit) => limit.to_string(),
            Self::Dht(on) | Self::Pex(on) | Self::Lsd(on) => on.to_string(),
            Self::Encryption(mode) => match mode {
                EncryptionMode::Allowed => "allowed",
                EncryptionMode::Required => "required",
                EncryptionMode::Disabled => "disabled",
            }
            .to_owned(),
        }
    }
}

fn display_limit<T: ToString>(limit: &Limit<T>) -> String {
    match limit {
        Limit::Unlimited => "unlimited".to_owned(),
        Limit::At(value) => value.to_string(),
    }
}

/// Reads an upload, and then does `with` what was read, off the async
/// runtime. An upload past the largest a config may be is refused before any
/// of it is decoded.
pub(super) async fn read_config<T: Send + 'static>(
    home: HomeFolder,
    input: ClientConfigInput,
    with: impl FnOnce(ReadConfig) -> Result<T> + Send + 'static,
) -> Result<T> {
    let largest = MAX_INPUT_BYTES.div_ceil(3) * 4;
    if input.config_base64.len() > largest
        || input
            .categories_base64
            .as_ref()
            .is_some_and(|categories| categories.len() > largest)
    {
        return Err(ClientConfigError::TooLarge.into());
    }
    spawn_blocking_with(move || with(decode_and_read(&home, input)?), |error| error).await
}

fn decode_and_read(
    home: &HomeFolder,
    input: ClientConfigInput,
) -> std::result::Result<ReadConfig, ClientConfigError> {
    let pairs = input.path_map.unwrap_or_default();
    let map = PathMap::read(pairs.into_iter().map(PathPair::from).collect())?;
    let config = decode(&input.config_base64)?;
    let categories = input.categories_base64.as_deref().map(decode).transpose()?;
    // A file no client is told from is read as one of them all the same, so
    // the reader says whether its size, its text or its contents are at fault.
    let client = input.client.map_or_else(
        || weaver_server_import::detect(&config).unwrap_or(SourceClient::Sabnzbd),
        Into::into,
    );
    let plan = weaver_server_import::parse(
        client,
        ImportInput {
            config: &config,
            categories: categories.as_deref(),
        },
    )?;
    Ok(ReadConfig::of(home, &map, client, plan))
}

fn decode(file: &str) -> std::result::Result<Vec<u8>, ClientConfigError> {
    base64::engine::general_purpose::STANDARD
        .decode(file.trim())
        .map_err(|_| ClientConfigError::invalid(InvalidReason::NotBase64))
}

impl ReadConfig {
    fn of(home: &HomeFolder, map: &PathMap, client: SourceClient, plan: ImportPlan) -> Self {
        let mut skipped = Skipped::default();
        for skip in &plan.skipped {
            skipped.count(skip.reason.into(), 1);
        }
        let commands = &plan.external_commands;
        let command_count = [&commands.on_added, &commands.on_finished]
            .into_iter()
            .flatten()
            .count();
        skipped.count(ImportSkipReason::ExternalCommand, command_count);
        for server in &plan.servers {
            skipped.unless(!server.optional);
            skipped.unless(match server.tls {
                TlsMode::Off | TlsMode::On(CertificateCheck::Strict) => true,
                TlsMode::On(
                    CertificateCheck::Off | CertificateCheck::Minimal | CertificateCheck::Medium,
                ) => false,
            });
        }
        let roots = home.roots(client, plan.folders.main.as_deref());
        let folders = folders(&roots, map, plan.folders, &mut skipped);
        let categories = categories(
            &roots,
            map,
            client,
            &folders,
            &plan.categories,
            &mut skipped,
        );
        Self {
            client,
            folders,
            categories,
            limits: ImportedLimits {
                download: storable_rate(plan.limits.download, &mut skipped),
                upload: storable_rate(plan.limits.upload, &mut skipped),
            },
            torrent: plan
                .torrent_settings
                .map(|settings| torrent_changes(map, settings, &mut skipped))
                .unwrap_or_default(),
            schedules: storable_schedules(plan.schedules, &mut skipped),
            server_identities: plan.servers.iter().map(identity).collect(),
            servers: plan.servers,
            scripts: plan.scripts,
            script_names: None,
            skipped: skipped.0,
        }
    }

    /// The folder scripts are taken from, when the config names one that is
    /// here.
    pub(super) fn scripts_folder(&self) -> Option<&str> {
        self.folders
            .iter()
            .find(|folder| {
                folder.kind == ImportFolderKind::Scripts
                    && folder.at.state == ImportFolderState::Usable
            })
            .map(|folder| folder.at.here())
    }
}

#[derive(Default)]
struct Skipped(BTreeMap<ImportSkipReason, u32>);

impl Skipped {
    fn count(&mut self, reason: ImportSkipReason, count: usize) {
        if count > 0 {
            *self.0.entry(reason).or_default() += count as u32;
        }
    }

    /// Counts a setting Weaver has no match for, unless there is none.
    fn unless(&mut self, nothing_lost: bool) {
        self.count(
            ImportSkipReason::NoWeaverSetting,
            usize::from(!nothing_lost),
        );
    }
}

// Where a folder may be for Weaver to use it.
#[derive(Clone, Copy)]
enum Reach {
    // Jobs work in it or are delivered to it: this machine or a share.
    JobFolder,
    ThisMachine,
}

// Whether a folder is there is asked of the disk itself. A path still relative
// here could not be completed, so it is no folder.
fn look_up(map: &PathMap, path: String, reach: Reach) -> FolderAt {
    let mapped = SourcePath::read(&path)
        .and_then(|path| map.of(&path))
        .map(|path| path.to_string_lossy().into_owned());
    let mut at = FolderAt {
        path,
        mapped,
        state: ImportFolderState::Missing,
    };
    let folder = Location::from_text(at.here());
    let within_reach = match (folder.local_path(), reach) {
        (Some(path), Reach::JobFolder | Reach::ThisMachine) => path.is_absolute(),
        (None, Reach::JobFolder) => true,
        (None, Reach::ThisMachine) => false,
    };
    at.state = if !within_reach {
        ImportFolderState::Missing
    } else {
        match Disk::local().stat_blocking(&folder) {
            Ok(found) if found.is_folder() => ImportFolderState::Usable,
            Ok(_) => ImportFolderState::NotAFolder,
            Err(_) => ImportFolderState::Missing,
        }
    };
    at
}

fn folders(
    roots: &FolderRoots<'_>,
    map: &PathMap,
    folders: ImportedFolders,
    skipped: &mut Skipped,
) -> Vec<ConfigFolder> {
    let mut found: Vec<ConfigFolder> = [
        (
            ImportFolderKind::Complete,
            folders.complete,
            Reach::JobFolder,
        ),
        (
            ImportFolderKind::Incomplete,
            folders.incomplete,
            Reach::JobFolder,
        ),
        (ImportFolderKind::Watch, folders.watch, Reach::ThisMachine),
    ]
    .into_iter()
    .filter_map(|(kind, path, reach)| {
        Some(ConfigFolder {
            kind,
            at: look_up(map, roots.complete(path?), reach),
        })
    })
    .collect();
    let scripts = folders.scripts.unwrap_or_default();
    let mut seen = BTreeSet::new();
    for path in scripts
        .split([',', ';'])
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(|path| roots.complete(path.to_owned()))
        .filter(|path| seen.insert(path.clone()))
    {
        let known = found
            .iter()
            .filter(|folder| folder.kind == ImportFolderKind::Scripts)
            .count();
        if known == MAX_SCRIPT_FOLDERS {
            skipped.count(ImportSkipReason::UnsupportedValue, 1);
            continue;
        }
        found.push(ConfigFolder {
            kind: ImportFolderKind::Scripts,
            at: look_up(map, path, Reach::ThisMachine),
        });
    }
    found
}

fn categories(
    roots: &FolderRoots<'_>,
    map: &PathMap,
    client: SourceClient,
    folders: &[ConfigFolder],
    categories: &[ImportedCategory],
    skipped: &mut Skipped,
) -> Vec<ConfigCategory> {
    // Completed as the client has it, so a category's folder is mapped once.
    let complete = folders
        .iter()
        .find(|folder| folder.kind == ImportFolderKind::Complete)
        .map(|folder| folder.at.path.as_str())
        .filter(|complete| root_of(complete).is_some());
    categories
        .iter()
        .filter_map(|category| {
            // SABnzbd's `*` is every other job's defaults, not a category.
            if category.name == "*" {
                skipped.unless(false);
                return None;
            }
            count_lost(category, skipped);
            let folder = match client {
                SourceClient::Sabnzbd | SourceClient::Nzbget => &category.folder,
                SourceClient::Qbittorrent => &category.save_path,
            };
            Some(ConfigCategory {
                name: category.name.clone(),
                folder: folder.clone().map(|folder| {
                    look_up(
                        map,
                        roots.complete_category(complete, folder),
                        Reach::JobFolder,
                    )
                }),
            })
        })
        .collect()
}

// What a category sets that a Weaver category has no setting for.
fn count_lost(category: &ImportedCategory, skipped: &mut Skipped) {
    skipped.unless(category.job_folders);
    skipped.unless(match category.scripts {
        // A script the category names is kept, on the script's own job.
        CategoryScripts::ClientDefault | CategoryScripts::Named(_) => true,
        CategoryScripts::NoScript => false,
    });
    skipped.unless(match category.priority {
        None | Some(CategoryPriority::ClientDefault) => true,
        Some(
            CategoryPriority::Force
            | CategoryPriority::High
            | CategoryPriority::Normal
            | CategoryPriority::Low
            | CategoryPriority::Paused
            | CategoryPriority::Stop,
        ) => false,
    });
    skipped.unless(category.post_processing.is_none());
}

pub(super) fn identity(server: &ImportedServer) -> ServerIdentity {
    ServerIdentity::new(&server.host, server.port, server.user_name.as_deref())
}

// The schedules whose rate the settings can hold.
fn storable_schedules(
    schedules: Vec<ImportedSchedule>,
    skipped: &mut Skipped,
) -> Vec<ImportedSchedule> {
    schedules
        .into_iter()
        .filter(|schedule| match &schedule.action {
            ImportedScheduleAction::DownloadLimit(rate)
            | ImportedScheduleAction::UploadLimit(rate) => {
                rate.is_none() || storable_rate(*rate, skipped).is_some()
            }
            ImportedScheduleAction::PauseDownload
            | ImportedScheduleAction::ResumeDownload
            | ImportedScheduleAction::PausePostProcessing
            | ImportedScheduleAction::ResumePostProcessing
            | ImportedScheduleAction::ServerOn(_)
            | ImportedScheduleAction::ServerOff(_)
            | ImportedScheduleAction::PauseAll
            | ImportedScheduleAction::ResumeAll
            | ImportedScheduleAction::PauseWatchFolder
            | ImportedScheduleAction::ResumeWatchFolder
            | ImportedScheduleAction::ScanWatchFolder
            | ImportedScheduleAction::FetchFeeds
            | ImportedScheduleAction::RunScript(_)
            | ImportedScheduleAction::QuotaOn
            | ImportedScheduleAction::QuotaOff
            | ImportedScheduleAction::RemoveFailed
            | ImportedScheduleAction::RemoveCompleted => true,
        })
        .collect()
}

// A rate the settings can hold.
fn storable_rate(rate: Option<u64>, skipped: &mut Skipped) -> Option<u64> {
    let kept = rate.filter(|rate| i64::try_from(*rate).is_ok());
    skipped.count(
        ImportSkipReason::UnsupportedValue,
        usize::from(rate.is_some() && kept.is_none()),
    );
    kept
}

fn torrent_changes(
    map: &PathMap,
    settings: TorrentSettings,
    skipped: &mut Skipped,
) -> Vec<TorrentChange> {
    // Every field is named, so a new one is placed here before this builds.
    let TorrentSettings {
        listen_port,
        ratio_limit,
        seeding_minutes_limit,
        inactive_seeding_minutes_limit,
        limit_action,
        limit_match,
        // Saved as the folder for complete jobs.
        default_save_path: _,
        temp_path,
        temp_path_enabled,
        max_connections,
        max_connections_per_torrent,
        max_uploads,
        max_uploads_per_torrent,
        dht,
        pex,
        lsd,
        anonymous_mode,
        encryption,
    } = settings;
    skipped.unless(max_connections_per_torrent.is_none());
    skipped.unless(max_uploads_per_torrent.is_none());
    skipped.unless(anonymous_mode.is_none());

    let port = match listen_port {
        Some(ListenPort::Fixed(port)) => Some(port),
        Some(ListenPort::Random) => {
            skipped.unless(false);
            None
        }
        None => None,
    };
    let ratio = ratio_limit.filter(|limit| match limit {
        Limit::Unlimited => true,
        Limit::At(ratio) => {
            let goal = ratio.is_finite() && *ratio >= 0.0;
            skipped.count(ImportSkipReason::UnsupportedValue, usize::from(!goal));
            goal
        }
    });
    // qBittorrent uses the folder only while it is switched on.
    let temp_path = match (temp_path, temp_path_enabled) {
        (Some(path), Some(true)) => Some(path),
        (Some(_), Some(false) | None) => {
            skipped.count(ImportSkipReason::IgnoredByClient, 1);
            None
        }
        (None, Some(true)) => {
            skipped.unless(false);
            None
        }
        (None, Some(false) | None) => None,
    };
    let mut session_limit = |limit: Option<Limit<u32>>| match limit? {
        Limit::Unlimited => Some(TorrentLimit::Unlimited),
        Limit::At(count) => {
            let count = NonZeroU32::new(count);
            skipped.count(
                ImportSkipReason::UnsupportedValue,
                usize::from(count.is_none()),
            );
            count.map(TorrentLimit::Count)
        }
    };
    let max_connections = session_limit(max_connections);
    let max_uploads = session_limit(max_uploads);

    [
        port.map(TorrentChange::ListenPort),
        ratio.map(TorrentChange::RatioLimit),
        seeding_minutes_limit.map(TorrentChange::SeedingMinutesLimit),
        inactive_seeding_minutes_limit.map(TorrentChange::InactiveSeedingMinutesLimit),
        limit_action.map(TorrentChange::LimitAction),
        limit_match.map(TorrentChange::LimitMatch),
        temp_path.map(|path| TorrentChange::TempPath(look_up(map, path, Reach::ThisMachine))),
        max_connections.map(TorrentChange::MaxConnections),
        max_uploads.map(TorrentChange::MaxUploads),
        dht.map(TorrentChange::Dht),
        pex.map(TorrentChange::Pex),
        lsd.map(TorrentChange::Lsd),
        encryption.map(TorrentChange::Encryption),
    ]
    .into_iter()
    .flatten()
    .collect()
}
