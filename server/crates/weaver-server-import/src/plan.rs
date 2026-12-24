// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{collections::BTreeSet, fmt};

use crate::{ImportError, ImportedValue, MAX_SCHEDULES, Secret};

/// Everything found in a client's config. A key of the file is either used
/// here or listed in `skipped`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ImportPlan {
    pub servers: Vec<ImportedServer>,
    pub folders: ImportedFolders,
    pub categories: Vec<ImportedCategory>,
    pub limits: ImportedLimits,
    pub schedules: Vec<ImportedSchedule>,
    pub scripts: Vec<ImportedScript>,
    /// qBittorrent only.
    pub external_commands: ExternalCommands,
    /// qBittorrent only.
    pub torrent_settings: Option<TorrentSettings>,
    /// Keys left out. A key the plan has a field for is not listed when the
    /// file leaves it empty.
    pub skipped: Vec<Skipped>,
}

impl ImportPlan {
    pub(crate) fn skip(&mut self, key: impl Into<String>, reason: SkipReason) {
        self.skipped.push(Skipped {
            key: key.into(),
            reason,
        });
    }

    pub(crate) fn schedule(&mut self, schedule: ImportedSchedule) -> Result<(), ImportError> {
        if self.schedules.len() == MAX_SCHEDULES {
            return Err(ImportError::TooManySchedules);
        }
        self.schedules.push(schedule);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedServer {
    pub display_name: String,
    pub host: String,
    pub port: u16,
    pub tls: TlsMode,
    pub user_name: Option<String>,
    pub password: Option<Secret>,
    pub connections: u32,
    /// 0 is asked first.
    pub priority: u32,
    pub enabled: bool,
    /// `None`: the client sets no retention limit.
    pub retention_days: Option<u32>,
    /// A job may finish without this server when it does not answer.
    pub optional: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    Off,
    On(CertificateCheck),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertificateCheck {
    /// The certificate is not checked.
    Off,
    Minimal,
    Medium,
    Strict,
}

/// Folders as the file gives them, with NZBGet's own `${...}` variables filled
/// in. Relative paths and `~/` are left alone, and nothing is looked up on
/// disk. `None`: not in the file, or set to nothing.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ImportedFolders {
    /// NZBGet's `MainDir`, or what it is when the file has none: its relative
    /// folders are under it.
    pub main: Option<String>,
    pub complete: Option<String>,
    pub incomplete: Option<String>,
    /// NZBGet accepts several, separated by `,` or `;`.
    pub scripts: Option<String>,
    pub watch: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedCategory {
    /// The client's own name. SABnzbd's `*` is what jobs without a category,
    /// and categories left on "Default", use.
    pub name: String,
    /// SABnzbd's and NZBGet's category folder, as written.
    pub folder: Option<String>,
    /// `false` when files go straight into `folder` (SABnzbd's trailing `*`).
    pub job_folders: bool,
    pub scripts: CategoryScripts,
    pub priority: Option<CategoryPriority>,
    /// `None`: the client's default.
    pub post_processing: Option<PostProcessing>,
    /// qBittorrent's save path, as written.
    pub save_path: Option<String>,
}

impl ImportedCategory {
    pub(crate) fn named(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            folder: None,
            job_folders: true,
            scripts: CategoryScripts::ClientDefault,
            priority: None,
            post_processing: None,
            save_path: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CategoryScripts {
    /// The scripts marked [`ImportedScript::is_default`] run.
    ClientDefault,
    /// The category turns scripts off.
    NoScript,
    Named(Vec<String>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CategoryPriority {
    /// SABnzbd's "Default": the priority of its `*` category.
    ClientDefault,
    Force,
    High,
    Normal,
    Low,
    Paused,
    Stop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostProcessing {
    DownloadOnly,
    Repair,
    RepairUnpack,
    RepairUnpackDelete,
    /// NZBGet's category switch, which says nothing about repair.
    UnpackOn,
    UnpackOff,
}

/// Rate caps in bytes per second. `None`: no cap, or none in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ImportedLimits {
    pub download: Option<u64>,
    pub upload: Option<u64>,
}

/// Something the client does at a time of day.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedSchedule {
    /// Empty: every day.
    pub days: BTreeSet<ImportedWeekday>,
    pub time: ImportedTime,
    pub enabled: bool,
    pub action: ImportedScheduleAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ImportedWeekday {
    Monday,
    Tuesday,
    Wednesday,
    Thursday,
    Friday,
    Saturday,
    Sunday,
}

impl ImportedWeekday {
    /// All three clients count from Monday, which is 1.
    pub(crate) const fn numbered(day: u32) -> Option<Self> {
        match day {
            1 => Some(Self::Monday),
            2 => Some(Self::Tuesday),
            3 => Some(Self::Wednesday),
            4 => Some(Self::Thursday),
            5 => Some(Self::Friday),
            6 => Some(Self::Saturday),
            7 => Some(Self::Sunday),
            _ => None,
        }
    }

    pub(crate) const fn next(self) -> Self {
        match self {
            Self::Monday => Self::Tuesday,
            Self::Tuesday => Self::Wednesday,
            Self::Wednesday => Self::Thursday,
            Self::Thursday => Self::Friday,
            Self::Friday => Self::Saturday,
            Self::Saturday => Self::Sunday,
            Self::Sunday => Self::Monday,
        }
    }
}

/// A moment on the client's 24-hour clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ImportedTime {
    At {
        hour: u8,
        minute: u8,
    },
    /// At this minute of every hour.
    EveryHour {
        minute: u8,
    },
}

impl ImportedTime {
    pub(crate) fn at(hour: u32, minute: u32) -> Option<Self> {
        Some(Self::At {
            hour: u8::try_from(hour).ok().filter(|hour| *hour < 24)?,
            minute: Self::minute(minute)?,
        })
    }

    pub(crate) fn every_hour(minute: u32) -> Option<Self> {
        Self::minute(minute).map(|minute| Self::EveryHour { minute })
    }

    fn minute(minute: u32) -> Option<u8> {
        u8::try_from(minute).ok().filter(|minute| *minute < 60)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportedScheduleAction {
    PauseDownload,
    ResumeDownload,
    PausePostProcessing,
    ResumePostProcessing,
    /// Bytes per second. `None`: no limit.
    DownloadLimit(Option<u64>),
    UploadLimit(Option<u64>),
    ServerOn(ImportedServerRef),
    ServerOff(ImportedServerRef),
    /// Downloads, the watched folder and RSS.
    PauseAll,
    ResumeAll,
    PauseWatchFolder,
    ResumeWatchFolder,
    ScanWatchFolder,
    FetchFeeds,
    RunScript(String),
    /// Downloads count towards the quota.
    QuotaOn,
    QuotaOff,
    /// Failed jobs leave the history, and their files go too.
    RemoveFailed,
    /// Completed jobs leave the history. Their files stay.
    RemoveCompleted,
}

/// A server as a schedule names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedServerRef {
    /// The display name of a server of the plan, and otherwise what the
    /// schedule says.
    pub name: String,
    /// Its place in [`ImportPlan::servers`]. `None`: the plan has no such
    /// server.
    pub server: Option<usize>,
}

impl ImportedServerRef {
    pub(crate) fn new(written: &str, server: Option<usize>, servers: &[ImportedServer]) -> Self {
        Self {
            name: server
                .and_then(|place| servers.get(place))
                .map_or(written, |server| server.display_name.as_str())
                .to_owned(),
            server,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedScript {
    /// The script as the config names it. NZBGet 23 and later may name an
    /// extension without a file extension.
    pub file_name: String,
    /// What the config shows the script runs on. Empty when the config does
    /// not say: NZBGet keeps that in the script itself.
    pub triggers: Vec<ScriptTrigger>,
    /// Runs for every category that names no scripts of its own.
    pub is_default: bool,
    /// Categories that name this script.
    pub categories: Vec<String>,
    pub options: Vec<ScriptOption>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScriptTrigger {
    PostProcessing,
    Queue,
    /// Before a job enters the queue: NZBGet's scan scripts and SABnzbd's
    /// pre-queue script.
    Scan,
    Scheduler,
    Feed,
    TorrentAdded,
    TorrentFinished,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptOption {
    pub name: String,
    pub value: ImportedValue,
}

/// qBittorrent's command lines, whole.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExternalCommands {
    pub on_added: Option<ExternalCommand>,
    pub on_finished: Option<ExternalCommand>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ExternalCommand {
    pub command_line: String,
    pub enabled: bool,
    pub trigger: ScriptTrigger,
}

/// The command line is not printed: it can carry a token.
impl fmt::Debug for ExternalCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalCommand")
            .field("enabled", &self.enabled)
            .field("trigger", &self.trigger)
            .finish_non_exhaustive()
    }
}

/// qBittorrent's session settings. `None`: the file does not set it, or sets
/// it to a value listed in [`ImportPlan::skipped`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TorrentSettings {
    pub listen_port: Option<ListenPort>,
    pub ratio_limit: Option<Limit<f64>>,
    pub seeding_minutes_limit: Option<Limit<u32>>,
    pub inactive_seeding_minutes_limit: Option<Limit<u32>>,
    pub limit_action: Option<LimitAction>,
    pub limit_match: Option<LimitMatch>,
    pub default_save_path: Option<String>,
    pub temp_path: Option<String>,
    pub temp_path_enabled: Option<bool>,
    pub max_connections: Option<Limit<u32>>,
    pub max_connections_per_torrent: Option<Limit<u32>>,
    pub max_uploads: Option<Limit<u32>>,
    pub max_uploads_per_torrent: Option<Limit<u32>>,
    pub dht: Option<bool>,
    pub pex: Option<bool>,
    pub lsd: Option<bool>,
    pub anonymous_mode: Option<bool>,
    pub encryption: Option<EncryptionMode>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit<T> {
    Unlimited,
    At(T),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListenPort {
    /// The client picks one.
    Random,
    Fixed(u16),
}

/// What happens to a torrent that reaches its share limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitAction {
    Stop,
    Remove,
    RemoveWithContent,
    SuperSeed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitMatch {
    /// The first limit reached counts.
    Any,
    /// Every limit must be reached.
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptionMode {
    Allowed,
    Required,
    Disabled,
}

/// A key that was read and left out. Only the name is kept, never the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    pub key: String,
    pub reason: SkipReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkipReason {
    /// Queue or history state, and how long the client keeps it.
    QueueOrHistory,
    /// The client's own web interface or API: addresses, names, passwords,
    /// keys.
    OwnInterface,
    Rss,
    Schedule,
    Notification,
    /// A setting of the client that this plan has no field for.
    NoPlanField,
    /// A script that runs at a moment no [`ScriptTrigger`] stands for.
    NoMatchingTrigger,
    /// A server or category without the parts the client itself requires.
    Incomplete,
    /// The client does not use the key either: an obsolete name, or a number
    /// after a gap.
    IgnoredByClient,
    /// A line that is not a setting at all. The key is `line N`.
    NotASetting,
    UnknownKey,
    UnsupportedValue,
}
