// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{ComplexObject, Enum, InputObject, SimpleObject};
use weaver_server_import::path_map::{PathMapError, PathPair};
use weaver_server_import::{SkipReason, SourceClient};

use weaver_server_api_types::post_processing::types::ScriptKindGql;
use weaver_server_api_types::settings::types::WeekdayGql;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportClient {
    Sabnzbd,
    Nzbget,
    Qbittorrent,
}

impl From<SourceClient> for ImportClient {
    fn from(client: SourceClient) -> Self {
        match client {
            SourceClient::Sabnzbd => Self::Sabnzbd,
            SourceClient::Nzbget => Self::Nzbget,
            SourceClient::Qbittorrent => Self::Qbittorrent,
        }
    }
}

impl From<ImportClient> for SourceClient {
    fn from(client: ImportClient) -> Self {
        match client {
            ImportClient::Sabnzbd => Self::Sabnzbd,
            ImportClient::Nzbget => Self::Nzbget,
            ImportClient::Qbittorrent => Self::Qbittorrent,
        }
    }
}

/// A part of a config, saved as one. Sections are saved in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Enum)]
pub enum ImportSection {
    Servers,
    Folders,
    Categories,
    Limits,
    Schedules,
    Scripts,
    TorrentSettings,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportFolderKind {
    Complete,
    Incomplete,
    Scripts,
    Watch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportFolderState {
    Usable,
    /// Not on this server, or not a full path.
    Missing,
    NotAFolder,
    /// Weaver's setting holds another folder, which is kept.
    AlreadySet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportScriptState {
    /// In the scripts folder.
    Found,
    Missing,
    /// In the scripts folder, and not a script Weaver can use.
    NotValid,
    /// More than one script has the name.
    Ambiguous,
    /// A script job has the script's name already.
    AlreadyAdded,
}

/// Another client's config file. No `Debug`: it holds the client's passwords.
#[derive(InputObject)]
pub struct ClientConfigInput {
    /// The client the file is from. Left out, the file tells.
    pub client: Option<ImportClient>,
    /// The config file, 4 MiB at most.
    pub config_base64: String,
    /// qBittorrent's `categories.json`, 4 MiB at most.
    pub categories_base64: Option<String>,
    /// Where the client's folders are on this server, when they are elsewhere:
    /// 64 pairs at most. A folder is under the pair that names the most of its
    /// path; one under none is where the config says.
    pub path_map: Option<Vec<ImportPathPairInput>>,
}

/// A folder as the other client saw it, and the same one on this server.
#[derive(InputObject)]
pub struct ImportPathPairInput {
    pub from: String,
    pub to: String,
}

impl From<ImportPathPairInput> for PathPair {
    fn from(pair: ImportPathPairInput) -> Self {
        Self {
            from: pair.from,
            to: pair.to,
        }
    }
}

/// What a config holds that Weaver can take. No password, script option or
/// command line is in it.
#[derive(Debug, SimpleObject)]
pub struct ClientConfigPreview {
    pub client: ImportClient,
    pub servers: Vec<ImportServerPreview>,
    pub folders: Vec<ImportFolderPreview>,
    pub categories: Vec<ImportCategoryPreview>,
    pub limits: ImportLimitsPreview,
    pub schedules: Vec<ImportSchedulePreview>,
    pub scripts: Vec<ImportScriptPreview>,
    pub torrent_settings: Vec<ImportTorrentSettingPreview>,
    /// How many of the config's settings are left out, once for each reason.
    pub skipped: Vec<ImportSkippedCount>,
}

#[derive(Debug, SimpleObject)]
pub struct ImportServerPreview {
    pub display_name: String,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub user_name: Option<String>,
    pub has_password: bool,
    pub connections: u32,
    pub enabled: bool,
    /// A server with the same host, port and user name is saved.
    pub already_saved: bool,
}

#[derive(Debug, SimpleObject)]
pub struct ImportFolderPreview {
    pub kind: ImportFolderKind,
    pub path: String,
    /// Where `pathMap` puts it, which is what is looked for and saved. Null
    /// when no pair is for it.
    pub mapped_path: Option<String>,
    pub state: ImportFolderState,
}

#[derive(Debug, SimpleObject)]
pub struct ImportCategoryPreview {
    pub name: String,
    pub folder: Option<String>,
    /// Where `pathMap` puts the folder, which is what is looked for and saved.
    /// Null when no pair is for it.
    pub mapped_folder: Option<String>,
    /// Null when the category has no folder.
    pub folder_state: Option<ImportFolderState>,
    pub already_saved: bool,
}

/// Bytes per second; null for no limit.
#[derive(Debug, SimpleObject)]
pub struct ImportLimitsPreview {
    pub download_bytes_per_second: Option<u64>,
    pub upload_bytes_per_second: Option<u64>,
}

/// One thing the client does at one time of day.
#[derive(Debug, SimpleObject)]
#[graphql(complex)]
pub struct ImportSchedulePreview {
    /// Empty for every day.
    pub days: Vec<WeekdayGql>,
    /// `HH:MM`, in 24-hour time.
    pub time: String,
    pub enabled: bool,
    pub action: ImportScheduleAction,
    /// The limit `DOWNLOAD_LIMIT` or `UPLOAD_LIMIT` sets; null for no limit,
    /// and for every other action.
    pub limit_bytes_per_sec: Option<u64>,
    /// The server `SERVER_ON` or `SERVER_OFF` names; null for every other
    /// action.
    pub server_name: Option<String>,
    /// The file name of the script `RUN_SCRIPT` runs; null for every other
    /// action.
    pub script_name: Option<String>,
    pub state: ImportScheduleState,
}

#[ComplexObject]
impl ImportSchedulePreview {
    /// A limit in bytes per second, null for no limit; the server's name; or
    /// the script's file name.
    #[graphql(deprecation = "Use limitBytesPerSec, serverName or scriptName.")]
    async fn detail(&self) -> Option<String> {
        self.limit_bytes_per_sec
            .map(|limit| limit.to_string())
            .or_else(|| self.server_name.clone())
            .or_else(|| self.script_name.clone())
    }
}

/// What a client does on a schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportScheduleAction {
    PauseDownload,
    ResumeDownload,
    PausePostProcessing,
    ResumePostProcessing,
    DownloadLimit,
    UploadLimit,
    ServerOn,
    ServerOff,
    /// Downloads, the watch folder and feeds.
    PauseAll,
    ResumeAll,
    PauseWatchFolder,
    ResumeWatchFolder,
    ScanWatchFolder,
    FetchFeeds,
    RunScript,
    QuotaOn,
    QuotaOff,
    /// Removes failed jobs from the history, with their files.
    RemoveFailed,
    /// Removes finished jobs from the history. Their files stay.
    RemoveCompleted,
}

/// What saving a schedule comes to, once the config's other parts are saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportScheduleState {
    CanAdd,
    /// A schedule with the same days, time and action is saved.
    AlreadySaved,
    /// No schedule of Weaver's does the same.
    NoWeaverAction,
    /// The server it is for is neither saved nor in the config.
    ServerNotSaved,
    ScriptMissing,
    ScriptNotValid,
    /// More than one script has the name.
    ScriptAmbiguous,
}

#[derive(Debug, SimpleObject)]
pub struct ImportScriptPreview {
    /// The script's name in the scripts folder; as the config writes it when
    /// it leads to no one script.
    pub file_name: String,
    /// What the config runs the script on, in Weaver's terms.
    pub triggers: Vec<ScriptKindGql>,
    pub option_count: u32,
    pub state: ImportScriptState,
}

#[derive(Debug, SimpleObject)]
pub struct ImportTorrentSettingPreview {
    pub setting: ImportTorrentSetting,
    pub value: String,
    /// Where `pathMap` puts a value that is a folder, which is what is looked
    /// for and saved. Null when no pair is for it.
    pub mapped_path: Option<String>,
}

/// A torrent setting Weaver has too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportTorrentSetting {
    ListenPort,
    RatioLimit,
    SeedingMinutesLimit,
    InactiveSeedingMinutesLimit,
    LimitAction,
    LimitMatch,
    TempPath,
    MaxConnections,
    MaxUploads,
    Dht,
    Pex,
    Lsd,
    Encryption,
}

#[derive(Debug, SimpleObject)]
pub struct ImportSkippedCount {
    pub reason: ImportSkipReason,
    pub count: u32,
}

/// Why a setting of the config is left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Enum)]
pub enum ImportSkipReason {
    QueueOrHistory,
    OwnInterface,
    Rss,
    Schedule,
    Notification,
    NoPlanField,
    NoMatchingTrigger,
    Incomplete,
    IgnoredByClient,
    NotASetting,
    UnknownKey,
    UnsupportedValue,
    /// A command line the client runs, which is not made a script job.
    ExternalCommand,
    /// Weaver has no setting that does the same.
    NoWeaverSetting,
}

impl From<SkipReason> for ImportSkipReason {
    fn from(reason: SkipReason) -> Self {
        match reason {
            SkipReason::QueueOrHistory => Self::QueueOrHistory,
            SkipReason::OwnInterface => Self::OwnInterface,
            SkipReason::Rss => Self::Rss,
            SkipReason::Schedule => Self::Schedule,
            SkipReason::Notification => Self::Notification,
            SkipReason::NoPlanField => Self::NoPlanField,
            SkipReason::NoMatchingTrigger => Self::NoMatchingTrigger,
            SkipReason::Incomplete => Self::Incomplete,
            SkipReason::IgnoredByClient => Self::IgnoredByClient,
            SkipReason::NotASetting => Self::NotASetting,
            SkipReason::UnknownKey => Self::UnknownKey,
            SkipReason::UnsupportedValue => Self::UnsupportedValue,
        }
    }
}

/// What is wrong with a config that cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "ClientConfigInvalidReason")]
pub enum InvalidReason {
    #[graphql(name = "NOT_BASE64")]
    NotBase64,
    #[graphql(name = "NOT_UTF8")]
    NotUtf8,
    LineTooLong,
    NewerVersion,
    Malformed,
    SectionTooDeep,
    NameTooLong,
    TooManyKeys,
    ExpansionTooLarge,
    CategoriesNotJson,
    TooManyServers,
    TooManyCategories,
    TooManyScripts,
    TooManyScriptOptions,
    TooManySchedules,
}

/// What is wrong with a `pathMap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "ClientConfigPathMapReason")]
pub enum PathMapReason {
    TooManyPairs,
    PathTooLong,
    /// `from` is not a full path, or has a `..` in it.
    From,
    /// `to` is not a full path of this server, or has a `..` in it.
    To,
}

impl From<PathMapError> for PathMapReason {
    fn from(error: PathMapError) -> Self {
        match error {
            PathMapError::TooManyPairs => Self::TooManyPairs,
            PathMapError::PathTooLong => Self::PathTooLong,
            PathMapError::From => Self::From,
            PathMapError::To => Self::To,
        }
    }
}

#[derive(Debug, SimpleObject)]
pub struct ClientConfigApplied {
    pub sections: Vec<ImportSectionResult>,
}

#[derive(Debug, SimpleObject)]
pub struct ImportSectionResult {
    pub section: ImportSection,
    /// How many were saved.
    pub applied: u32,
    /// How many Weaver had already, and kept as they were.
    pub already_saved: u32,
    pub refused: Vec<ImportRefusal>,
}

impl ImportSectionResult {
    pub(super) const fn new(section: ImportSection) -> Self {
        Self {
            section,
            applied: 0,
            already_saved: 0,
            refused: Vec::new(),
        }
    }

    pub(super) fn refuse(&mut self, name: impl Into<String>, code: ImportRefusalCode) {
        self.refused.push(ImportRefusal {
            name: name.into(),
            code,
            candidates: None,
        });
    }

    /// Refuses a script whose name `candidates` scripts have.
    pub(super) fn refuse_ambiguous(&mut self, name: impl Into<String>, candidates: u32) {
        self.refused.push(ImportRefusal {
            name: name.into(),
            code: ImportRefusalCode::ScriptAmbiguous,
            candidates: Some(candidates),
        });
    }
}

#[derive(Debug, SimpleObject)]
pub struct ImportRefusal {
    /// The server's host, the folder's path, the category's or script's name,
    /// the port, or what a schedule does or is for.
    pub name: String,
    pub code: ImportRefusalCode,
    /// How many scripts have the name, under `SCRIPT_AMBIGUOUS`.
    pub candidates: Option<u32>,
}

/// Why something of the config was not saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ImportRefusalCode {
    ServerNotValid,
    /// Not on this server, or not a full path. A category it belongs to is
    /// saved without a folder.
    FolderMissing,
    NotAFolder,
    FolderUnreadable,
    /// Weaver takes scripts from one folder; another of the config's was
    /// saved.
    OneScriptsFolder,
    /// Weaver's setting holds another folder, which is kept.
    FolderAlreadySet,
    CategoryNameInvalid,
    ScriptMissing,
    ScriptNotValid,
    /// More than one script has the name, and NZBGet takes them in no fixed
    /// order.
    ScriptAmbiguous,
    /// The config does not say which queue event starts the script.
    QueueEventNotNamed,
    /// A script job has one trigger; the script's job was made with another.
    OneTriggerPerJob,
    /// The environment sets the port.
    ListenPortPinned,
    /// No schedule of Weaver's does the same.
    NoWeaverAction,
    /// The server a schedule is for is not saved.
    ServerNotSaved,
}

impl ImportFolderState {
    /// Why a folder in this state is not saved.
    pub(super) const fn refusal(self) -> Option<ImportRefusalCode> {
        match self {
            Self::Usable => None,
            Self::Missing => Some(ImportRefusalCode::FolderMissing),
            Self::NotAFolder => Some(ImportRefusalCode::NotAFolder),
            Self::AlreadySet => Some(ImportRefusalCode::FolderAlreadySet),
        }
    }
}
