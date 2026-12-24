// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reads the config files of SABnzbd, NZBGet and qBittorrent into a typed
//! [`ImportPlan`]. Bytes in, plan out: nothing here touches the disk, the
//! network or the database.

mod detect;
mod error;
mod nzbget;
pub mod path_map;
mod plan;
mod qbittorrent;
mod sabnzbd;
mod scripts;
mod secret;
#[cfg(test)]
mod tests;
mod text;

pub use detect::detect;
pub use error::ImportError;
pub use plan::{
    CategoryPriority, CategoryScripts, CertificateCheck, EncryptionMode, ExternalCommand,
    ExternalCommands, ImportPlan, ImportedCategory, ImportedFolders, ImportedLimits,
    ImportedSchedule, ImportedScheduleAction, ImportedScript, ImportedServer, ImportedServerRef,
    ImportedTime, ImportedWeekday, Limit, LimitAction, LimitMatch, ListenPort, PostProcessing,
    ScriptOption, ScriptTrigger, SkipReason, Skipped, TlsMode, TorrentSettings,
};
pub use secret::{ImportedValue, Secret};

/// Largest config or `categories.json` file read.
pub const MAX_INPUT_BYTES: usize = 4 * 1024 * 1024;
/// Longest line read. An option's value after expansion has the same bound.
pub const MAX_LINE_BYTES: usize = 64 * 1024;
/// Longest section name or key.
pub const MAX_NAME_BYTES: usize = 1024;
/// Most keys one file may hold.
pub const MAX_KEYS: usize = 32 * 1024;
pub const MAX_SERVERS: usize = 64;
pub const MAX_CATEGORIES: usize = 512;
pub const MAX_SCRIPTS: usize = 256;
pub const MAX_SCRIPT_OPTIONS: usize = 1024;
pub const MAX_SCHEDULES: usize = 256;

/// The client a config file belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceClient {
    Sabnzbd,
    Nzbget,
    Qbittorrent,
}

/// The uploaded bytes. No `Debug`: they hold the client's passwords.
#[derive(Clone, Copy)]
pub struct ImportInput<'a> {
    /// `sabnzbd.ini`, `nzbget.conf` or `qBittorrent.conf` (`qBittorrent.ini`).
    pub config: &'a [u8],
    /// qBittorrent's `categories.json`. The other clients have none, and it is
    /// not read for them.
    pub categories: Option<&'a [u8]>,
}

/// Reads one client's config into a plan.
pub fn parse(client: SourceClient, input: ImportInput<'_>) -> Result<ImportPlan, ImportError> {
    let text = text::decode(input.config)?;
    let found = detect::detect_text(text);
    if found != Some(client) {
        return Err(ImportError::NotThisClient {
            expected: client,
            found,
        });
    }
    match client {
        SourceClient::Sabnzbd => sabnzbd::parse(text),
        SourceClient::Nzbget => nzbget::parse(text),
        SourceClient::Qbittorrent => qbittorrent::parse(text, input.categories),
    }
}
