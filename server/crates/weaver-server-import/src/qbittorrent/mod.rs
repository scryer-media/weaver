// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `qBittorrent.conf` and `categories.json`. The source files named below are
//! qBittorrent's.

mod ini;
pub(crate) mod keys;
mod schedule;
mod value;

use std::collections::HashMap;

use self::value::QtValue;
use crate::{
    EncryptionMode, ExternalCommand, ImportError, ImportPlan, ImportedCategory, Limit, LimitAction,
    LimitMatch, ListenPort, MAX_CATEGORIES, ScriptTrigger, SkipReason, TorrentSettings,
    text::{decode_unlined, filled},
};

const CATEGORIES: &str = "BitTorrent/Session/Categories";
const MAX_RATIO_ACTION: &str = "BitTorrent/Session/MaxRatioAction";
const USE_RANDOM_PORT: &str = "BitTorrent/Session/UseRandomPort";

struct Setting {
    key: String,
    value: QtValue,
    used: bool,
}

struct Settings {
    settings: Vec<Setting>,
    index: HashMap<String, usize>,
    /// `Meta/MigrationVersion`: which of the client's own renames (upgrade.cpp
    /// L643) the file has been through.
    version: i64,
}

impl Settings {
    fn new(read: Vec<(String, QtValue)>) -> Self {
        let mut settings: Vec<Setting> = Vec::with_capacity(read.len());
        let mut index = HashMap::with_capacity(read.len());
        for (key, value) in read {
            match index.get(&key) {
                // The last one counts.
                Some(position) => {
                    let setting: &mut Setting = &mut settings[*position];
                    setting.value = value;
                }
                None => {
                    index.insert(key.clone(), settings.len());
                    settings.push(Setting {
                        key,
                        value,
                        used: false,
                    });
                }
            }
        }
        let version = index
            .get("Meta/MigrationVersion")
            .and_then(|position: &usize| settings[*position].value.int())
            .unwrap_or(0);
        Self {
            settings,
            index,
            version,
        }
    }

    fn position(&self, key: &str) -> Option<usize> {
        let position = *self.index.get(key)?;
        (self.settings[position].value != QtValue::Unset).then_some(position)
    }

    /// Where the value the client would use is. Up to version 1 the old name
    /// is copied over the new one; afterwards the old one is not read.
    fn find(&self, key: &str) -> Option<usize> {
        let old = (self.version < 2)
            .then(|| keys::old_name(key))
            .flatten()
            .and_then(|old| self.position(old));
        old.or_else(|| self.position(key))
    }

    /// Reads one setting. A value `convert` does not know is reported.
    fn take<T>(
        &mut self,
        key: &str,
        plan: &mut ImportPlan,
        convert: impl FnOnce(&QtValue) -> Option<T>,
    ) -> Option<T> {
        let position = self.find(key)?;
        self.settings[position].used = true;
        let setting = &self.settings[position];
        let value = convert(&setting.value);
        if value.is_none() {
            plan.skip(setting.key.as_str(), SkipReason::UnsupportedValue);
        }
        value
    }

    /// Leaves one setting out, for this reason.
    fn leave(&mut self, key: &str, reason: SkipReason, plan: &mut ImportPlan) {
        if let Some(position) = self.find(key) {
            self.settings[position].used = true;
            plan.skip(self.settings[position].key.as_str(), reason);
        }
    }
}

pub(crate) fn parse(text: &str, categories: Option<&[u8]>) -> Result<ImportPlan, ImportError> {
    let mut plan = ImportPlan::default();
    let mut settings = Settings::new(ini::read(text, &mut plan)?);

    let torrent = read_session(&mut settings, &mut plan);
    plan.folders.complete = torrent.default_save_path.clone();
    if torrent.temp_path_enabled == Some(true) {
        plan.folders.incomplete = torrent.temp_path.clone();
    }
    plan.torrent_settings = Some(torrent);

    // sessionimpl.cpp L583-L584: KiB per second, 0 for no cap.
    plan.limits.download = settings
        .take("BitTorrent/Session/GlobalDLSpeedLimit", &mut plan, rate)
        .flatten();
    plan.limits.upload = settings
        .take("BitTorrent/Session/GlobalUPSpeedLimit", &mut plan, rate)
        .flatten();

    schedule::read(&mut settings, &mut plan)?;

    // preferences.cpp L1260-L1299.
    plan.external_commands.on_added = read_command(
        &mut settings,
        &mut plan,
        [
            "AutoRun/OnTorrentAdded/Enabled",
            "AutoRun/OnTorrentAdded/Program",
        ],
        ScriptTrigger::TorrentAdded,
    );
    plan.external_commands.on_finished = read_command(
        &mut settings,
        &mut plan,
        ["AutoRun/enabled", "AutoRun/program"],
        ScriptTrigger::TorrentFinished,
    );

    read_watched(&mut settings, &mut plan);
    match categories {
        Some(bytes) => read_categories(bytes, &mut plan)?,
        None => read_old_categories(&mut settings, &mut plan)?,
    }

    for setting in settings.settings.iter().filter(|setting| !setting.used) {
        let reason = match setting.key.as_str() {
            // Only read while there is no categories.json, sessionimpl.cpp L6006.
            CATEGORIES => SkipReason::IgnoredByClient,
            MAX_RATIO_ACTION if settings.version >= 7 => SkipReason::IgnoredByClient,
            USE_RANDOM_PORT => SkipReason::IgnoredByClient,
            // Read, and overruled by its old name.
            key if keys::old_name(key).is_some() => SkipReason::IgnoredByClient,
            _ if setting.value == QtValue::Unset => SkipReason::IgnoredByClient,
            key => keys::skip_reason(key),
        };
        plan.skip(setting.key.as_str(), reason);
    }
    Ok(plan)
}

/// sessionimpl.cpp L488-L613.
fn read_session(settings: &mut Settings, plan: &mut ImportPlan) -> TorrentSettings {
    let mut torrent = TorrentSettings {
        // L593; without a port the client picks one, L671.
        listen_port: settings.take("BitTorrent/Session/Port", plan, |value| {
            match value.int()? {
                port if port <= 0 => Some(ListenPort::Random),
                port => u16::try_from(port).ok().map(ListenPort::Fixed),
            }
        }),
        // L565.
        ratio_limit: settings.take("BitTorrent/Session/GlobalMaxRatio", plan, |value| {
            value.float().map(|ratio| {
                if ratio < 0.0 {
                    Limit::Unlimited
                } else {
                    Limit::At(ratio)
                }
            })
        }),
        // L566 and L568.
        seeding_minutes_limit: settings.take(
            "BitTorrent/Session/GlobalMaxSeedingMinutes",
            plan,
            limit,
        ),
        inactive_seeding_minutes_limit: settings.take(
            "BitTorrent/Session/GlobalMaxInactiveSeedingMinutes",
            plan,
            limit,
        ),
        limit_action: None,
        // L609.
        limit_match: settings.take(
            "BitTorrent/Session/ShareLimitsMode",
            plan,
            |value| match value.text()?.as_str() {
                "MatchAny" => Some(LimitMatch::Any),
                "MatchAll" => Some(LimitMatch::All),
                _ => None,
            },
        ),
        // L611-L613.
        default_save_path: folder(settings, "BitTorrent/Session/DefaultSavePath", plan),
        temp_path: folder(settings, "BitTorrent/Session/TempPath", plan),
        temp_path_enabled: settings.take("BitTorrent/Session/TempPathEnabled", plan, QtValue::bool),
        // L545-L548.
        max_connections: settings.take("BitTorrent/Session/MaxConnections", plan, limit),
        max_connections_per_torrent: settings.take(
            "BitTorrent/Session/MaxConnectionsPerTorrent",
            plan,
            limit,
        ),
        max_uploads: settings.take("BitTorrent/Session/MaxUploads", plan, limit),
        max_uploads_per_torrent: settings.take(
            "BitTorrent/Session/MaxUploadsPerTorrent",
            plan,
            limit,
        ),
        // L488-L490 and L525.
        dht: settings.take("BitTorrent/Session/DHTEnabled", plan, QtValue::bool),
        pex: settings.take("BitTorrent/Session/PeXEnabled", plan, QtValue::bool),
        lsd: settings.take("BitTorrent/Session/LSDEnabled", plan, QtValue::bool),
        anonymous_mode: settings.take(
            "BitTorrent/Session/AnonymousModeEnabled",
            plan,
            QtValue::bool,
        ),
        // L599; any other number turns it off, L2014.
        encryption: settings.take("BitTorrent/Session/Encryption", plan, |value| {
            value.int().map(|mode| match mode {
                0 => EncryptionMode::Allowed,
                1 => EncryptionMode::Required,
                _ => EncryptionMode::Disabled,
            })
        }),
    };
    // upgrade.cpp L116: before version 1 a switch asked for a random port.
    if settings.version < 1 && settings.take(USE_RANDOM_PORT, plan, QtValue::bool) == Some(true) {
        torrent.listen_port = Some(ListenPort::Random);
    }
    // L607.
    torrent.limit_action = settings.take("BitTorrent/Session/ShareLimitAction", plan, |value| {
        // sharelimits.h L51.
        match value.text()?.as_str() {
            "Stop" => Some(LimitAction::Stop),
            "Remove" => Some(LimitAction::Remove),
            "RemoveWithContent" => Some(LimitAction::RemoveWithContent),
            "EnableSuperSeeding" => Some(LimitAction::SuperSeed),
            _ => None,
        }
    });
    // upgrade.cpp L490: before version 7 the action was a number.
    if settings.version < 7 {
        let old = settings.take(MAX_RATIO_ACTION, plan, |value| match value.int()? {
            0 => Some(LimitAction::Stop),
            1 => Some(LimitAction::Remove),
            2 => Some(LimitAction::SuperSeed),
            3 => Some(LimitAction::RemoveWithContent),
            _ => None,
        });
        torrent.limit_action = old.or(torrent.limit_action);
    }
    torrent
}

fn folder(settings: &mut Settings, key: &str, plan: &mut ImportPlan) -> Option<String> {
    settings
        .take(key, plan, QtValue::text)
        .and_then(|path| filled(&path))
}

/// Below 0 is no limit.
fn limit(value: &QtValue) -> Option<Limit<u32>> {
    match value.int()? {
        value if value < 0 => Some(Limit::Unlimited),
        value => u32::try_from(value).ok().map(Limit::At),
    }
}

fn rate(value: &QtValue) -> Option<Option<u64>> {
    let value = u32::try_from(value.int()?).ok()?;
    Some((value > 0).then_some(u64::from(value) * 1024))
}

fn read_command(
    settings: &mut Settings,
    plan: &mut ImportPlan,
    [enabled, program]: [&str; 2],
    trigger: ScriptTrigger,
) -> Option<ExternalCommand> {
    let enabled = settings.take(enabled, plan, QtValue::bool);
    let command_line = folder(settings, program, plan)?;
    Some(ExternalCommand {
        command_line,
        enabled: enabled.unwrap_or(false),
        trigger,
    })
}

/// torrentfileswatcher.cpp L207. Newer versions keep watched folders in
/// `watched_folders.json`.
fn read_watched(settings: &mut Settings, plan: &mut ImportPlan) {
    let watched = settings.take(
        "Preferences/Downloads/ScanDirsV2",
        plan,
        |value| match value.map()? {
            [] => Some(None),
            [(path, _)] => Some(Some(path.clone())),
            _ => None,
        },
    );
    plan.folders.watch = watched.flatten();
}

/// sessionimpl.cpp L5987: names and save paths, from before categories.json.
fn read_old_categories(settings: &mut Settings, plan: &mut ImportPlan) -> Result<(), ImportError> {
    let stored = settings.take(CATEGORIES, plan, |value| value.map().map(<[_]>::to_vec));
    for (name, path) in stored.unwrap_or_default() {
        push_category(&name, path.text().as_deref().and_then(filled), plan)?;
    }
    Ok(())
}

/// categoryoptions.cpp L35.
fn read_categories(bytes: &[u8], plan: &mut ImportPlan) -> Result<(), ImportError> {
    let text = decode_unlined(bytes)?;
    let categories: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(text).map_err(|_| ImportError::CategoriesNotJson)?;
    let mut categories: Vec<_> = categories.into_iter().collect();
    categories.sort_by(|(a, _), (b, _)| a.cmp(b));
    for (name, options) in categories {
        let base = format!("categories.json: {name}");
        let mut save_path = None;
        match options.as_object() {
            Some(options) => {
                for (key, value) in options {
                    let reason = match key.as_str() {
                        "save_path" => match value.as_str() {
                            Some(path) => {
                                save_path = filled(path);
                                continue;
                            }
                            None => SkipReason::UnsupportedValue,
                        },
                        "download_path"
                        | "ratio_limit"
                        | "seeding_time_limit"
                        | "inactive_seeding_time_limit"
                        | "share_limit_action"
                        | "share_limits_mode" => SkipReason::NoPlanField,
                        _ => SkipReason::UnknownKey,
                    };
                    plan.skip(format!("{base}.{key}"), reason);
                }
            }
            None => plan.skip(base, SkipReason::UnsupportedValue),
        }
        push_category(&name, save_path, plan)?;
    }
    Ok(())
}

fn push_category(
    name: &str,
    save_path: Option<String>,
    plan: &mut ImportPlan,
) -> Result<(), ImportError> {
    if plan.categories.len() == MAX_CATEGORIES {
        return Err(ImportError::TooManyCategories);
    }
    let mut category = ImportedCategory::named(name);
    category.save_path = save_path;
    plan.categories.push(category);
    Ok(())
}
