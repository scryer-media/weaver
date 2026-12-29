// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use crate::proxies::ProxiesNetworkPersistenceQueries;
use crate::servers::queries::ServersQueries;
use crate::servers::service_queries::ServersServiceInternalQueries;
use weaver_server_base::runtime::hardware_profile::HardwareProfile;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::error::Refusal;
use weaver_server_db::persistence::refusal_code::RefusalCode;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, max_rows_for_tx};
use weaver_server_db::persistence::{RefusalReason, SettingStoreFault, StateError};
use weaver_server_ingest::watch_folder::{WatchFolderConfig, WatchFolderMode};
use weaver_server_jobs::jobs::duplicate::{DuplicateAction, DuplicatePolicy};
use weaver_server_secrets::SecretId;
use weaver_server_secrets::store::secrets_exist_tx;
use weaver_server_settings::categories::queries::CategoriesQueries;
use weaver_server_settings::categories::service::CategoriesServiceInternalQueries;
use weaver_server_settings::settings::model::{
    BlocklistSource, Config, ContentLayout, CrossSeedMatch, CrossSeedingState,
    DeliveryNamingOverrides, DirectStoreOverrides, Leaf, MetricsConfig, PeerTransport,
    PeerTransports, PerJobSeries, PostingConfig, RetryOverrides, SearchSources, SeedTimeCounting,
    SeedingAction, SeedingGoalMode, SeedingPolicy, TorrentConfig, TorrentEncryption,
};
use weaver_server_settings::settings::persistence::SettingsPersistenceQueries;
use weaver_server_settings::settings::queries::SettingsInternalQueries;
use weaver_server_settings::settings::record::SettingRecord;

/// Serialize settings edits from their initial snapshot through publication.
/// Readers keep using the last committed configuration during database I/O.
pub static SETTINGS_MUTATION_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// The key the IP filter's address or path is stored under. An address may link
// named secrets, each with a row of its own beside it.
pub const BLOCKLIST_KEY: &str = "torrent.blocklist";

// The key the chosen hardware profile is stored under. Absent until an
// operator picks one.
pub const HARDWARE_PROFILE_SETTING: &str = "hardware_profile";

// Keys earlier releases stored that nothing reads any more. Loading the
// config removes them, so an old database or a restored backup does not
// carry a setting the product no longer has.
pub const RETIRED_SETTING_KEYS: &[&str] = &[
    "ip_replacement_trial_extra_connections",
    "direct_store.enabled",
    "direct_unpack.enabled",
    "buffer_pool.small_count",
    "buffer_pool.medium_count",
    "buffer_pool.large_count",
];

// The torrent listen port. Absent until the first load draws one.
const BASE_PORT_KEY: &str = "torrent.base_port";

// What cross-seeding keeps stored as it was while it is off.
const CROSS_SEED_SEARCH_KEY: &str = "torrent.cross_seed_search";
const CROSS_SEED_USENET_JOBS_KEY: &str = "torrent.cross_seed_usenet_jobs";

// Whether usenet posting is on. Absent is off.
pub const POSTING_ENABLED_KEY: &str = "posting.enabled";

/// The environment variable that pins the torrent listen port for a run.
/// It is read once at start-up and handed to the database
/// (`Database::set_torrent_port_pin`); nothing below reads the environment
/// for it.
pub const TORRENT_PORT_ENV: &str = "WEAVER_TORRENT_PORT";

/// A value of [`TORRENT_PORT_ENV`] that names no port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentPortInvalid {
    pub value: String,
}

impl std::fmt::Display for TorrentPortInvalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{TORRENT_PORT_ENV} must be a port from 0 to 65535, not {:?}",
            self.value
        )
    }
}

impl std::error::Error for TorrentPortInvalid {}

/// The torrent listen port `value`, the value of [`TORRENT_PORT_ENV`], pins:
/// none when it is unset or blank, else the port it names, valid as the
/// stored port is. Anything else is refused.
pub fn torrent_port_pin(value: Option<&str>) -> Result<Option<u16>, TorrentPortInvalid> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    value.parse().map(Some).map_err(|_| TorrentPortInvalid {
        value: value.to_owned(),
    })
}

pub trait SettingsServiceInternalQueries {
    fn chosen_base_port(&self) -> Result<u16, StateError>;
}

impl SettingsServiceInternalQueries for SqlDatabase {
    // The listen port of a database that names none: drawn at random the
    // first time, then kept, so peers and forwarded ports find it again.
    fn chosen_base_port(&self) -> Result<u16, StateError> {
        use crate::torrents::sessions::{LISTEN_PORTS, random_port};
        let drawn = random_port(LISTEN_PORTS)?;
        let stored = self.setting_or_insert(BASE_PORT_KEY, &drawn.to_string())?;
        stored.parse().map_err(|_| {
            SettingStoreFault::NotAPort {
                key: BASE_PORT_KEY,
                stored: stored.clone(),
            }
            .into()
        })
    }
}

/// One settings edit. The supported fields are a fixed key set, so all
/// upserts and removals fit in one statement each on either database.
#[derive(Default)]
pub struct SettingsEdit {
    settings: std::collections::BTreeMap<&'static str, Option<String>>,
    bandwidth: Option<crate::proxies::Bandwidth>,
}

impl SettingsEdit {
    pub fn set(&mut self, key: &'static str, value: impl ToString) {
        self.optional(key, Some(value.to_string()));
    }

    pub fn remove(&mut self, key: &'static str) {
        self.optional(key, None);
    }

    fn optional(&mut self, key: &'static str, value: Option<String>) {
        self.settings.insert(key, value);
    }

    pub fn upload_cap(&mut self, cap: Option<u64>) {
        self.optional(SEEDING_UPLOAD_CAP, cap.map(|v| v.to_string()));
    }

    pub fn posting(&mut self, enabled: bool) {
        self.set(POSTING_ENABLED_KEY, enabled);
    }

    pub fn seeding(&mut self, policy: Option<&SeedingPolicy>) {
        let Some(policy) = policy.map(|policy| policy.at_global()) else {
            for key in SEEDING_KEYS {
                self.remove(key);
            }
            return;
        };
        let optional = [
            (
                SEEDING_RATIO_GOAL,
                policy.ratio_goal.set().map(|v| v.to_string()),
            ),
            (
                SEEDING_SEED_TIME_GOAL_MINUTES,
                policy.seed_time_goal_minutes.set().map(|v| v.to_string()),
            ),
            (
                SEEDING_INACTIVE_GOAL_MINUTES,
                policy.inactive_goal_minutes.set().map(|v| v.to_string()),
            ),
        ];
        for (key, value) in optional {
            self.optional(key, value);
        }
        let mode = policy.mode.set().unwrap_or_default();
        let action = policy.action.set().unwrap_or_default();
        self.set(SEEDING_MODE, mode.as_str());
        self.set(SEEDING_ACTION, action.as_str());
        let counting = policy.seed_time_counting.set().unwrap_or_default();
        self.set(SEEDING_SEED_TIME_COUNTING, counting.as_str());
    }

    pub fn torrent(&mut self, torrent: &TorrentConfig) {
        let transports = torrent.transports;
        for (key, value) in [
            ("torrent.enabled", torrent.enabled.to_string()),
            ("torrent.upnp", torrent.upnp.to_string()),
            ("torrent.encryption", torrent.encryption.as_str().to_owned()),
            (
                "torrent.max_active_downloads",
                torrent.max_active_downloads.to_string(),
            ),
            (
                "torrent.max_peers_total",
                torrent.max_peers_total.to_string(),
            ),
            ("torrent.unpack", torrent.unpack.to_string()),
            (
                "torrent.connections_limit",
                torrent.connections_limit.to_string(),
            ),
            (
                "torrent.unchoke_slots_limit",
                torrent.unchoke_slots_limit.to_string(),
            ),
            (
                "torrent.connection_speed",
                torrent.connection_speed.to_string(),
            ),
            (
                "torrent.tcp_send_buffer_bytes",
                torrent.tcp_send_buffer_bytes.to_string(),
            ),
            (
                "torrent.stop_tracker_timeout_secs",
                torrent.stop_tracker_timeout_secs.to_string(),
            ),
            (
                "torrent.blocklist_enabled",
                torrent.blocklist_enabled.to_string(),
            ),
            (
                "torrent.block_privileged_ports",
                torrent.block_privileged_ports.to_string(),
            ),
            (
                "torrent.filter_trackers",
                torrent.filter_trackers.to_string(),
            ),
            ("torrent.dht", torrent.dht.to_string()),
            ("torrent.lsd", torrent.lsd.to_string()),
            ("torrent.pex", torrent.pex.to_string()),
            (
                "torrent.dont_count_slow_torrents",
                torrent.dont_count_slow_torrents.to_string(),
            ),
            (
                "torrent.slow_download_rate_kib",
                torrent.slow_download_rate_kib.to_string(),
            ),
            (
                "torrent.slow_inactive_secs",
                torrent.slow_inactive_secs.to_string(),
            ),
            (
                "torrent.cross_seed_match",
                torrent.cross_seed_match.as_str().to_owned(),
            ),
            (
                "torrent.cross_seed_full_check",
                torrent.cross_seed_full_check.to_string(),
            ),
            (
                "torrent.cross_seed_partial_max_missing_percent",
                torrent.cross_seed_partial_max_missing_percent.to_string(),
            ),
            (
                "torrent.cross_seed_partial_max_missing_bytes",
                torrent.cross_seed_partial_max_missing_bytes.to_string(),
            ),
            (
                "torrent.cross_seed_dry_run",
                torrent.cross_seed_dry_run.to_string(),
            ),
            ("torrent.webrtc", torrent.webrtc.to_string()),
            ("torrent.stun_server", torrent.stun_server.clone()),
            (
                "torrent.allow_multiple_connections_per_ip",
                torrent.allow_multiple_connections_per_ip.to_string(),
            ),
            ("torrent.peer_tcp", transports.tcp.to_string()),
            ("torrent.peer_utp", transports.utp.to_string()),
            (
                "torrent.prefer_downloading",
                transports.prefer_downloading.as_str().to_owned(),
            ),
            (
                "torrent.prefer_seeding",
                transports.prefer_seeding.as_str().to_owned(),
            ),
            ("torrent.ssl_enabled", torrent.ssl_enabled.to_string()),
            (
                "torrent.dht_bootstrap_nodes",
                torrent.dht_bootstrap_nodes.clone(),
            ),
        ] {
            self.set(key, value);
        }
        // A pinned port belongs to the environment. Preserve the saved port.
        if !torrent.base_port_pinned {
            self.set(BASE_PORT_KEY, torrent.base_port);
        }
        // Off in a build without cross-seeding, or without search sources for
        // the search of them, whatever is stored: what is stored is kept. So
        // it is with cross-seeding off, for when it is turned on again.
        if torrent.cross_seeding.in_build() {
            self.set("torrent.cross_seed_enabled", torrent.cross_seed_enabled);
        }
        match torrent.cross_seeding {
            CrossSeedingState::On => {
                match torrent.search_sources {
                    SearchSources::Built => {
                        self.set(CROSS_SEED_SEARCH_KEY, torrent.cross_seed_search);
                    }
                    SearchSources::LeftOut => {}
                }
                self.set(CROSS_SEED_USENET_JOBS_KEY, torrent.cross_seed_usenet_jobs);
            }
            CrossSeedingState::Off | CrossSeedingState::LeftOut => {}
        }
        for (key, value) in [
            (
                "torrent.announce_port",
                torrent.announce_port.map(|port| port.to_string()),
            ),
            (
                "torrent.session_dir",
                torrent
                    .session_dir
                    .as_deref()
                    .and_then(|dir| dir.to_str())
                    .map(str::to_owned),
            ),
            (
                "torrent.ssl_port",
                torrent.ssl_port.map(|port| port.to_string()),
            ),
            (BLOCKLIST_KEY, torrent.blocklist.clone()),
            (
                "torrent.banned_ips",
                (!torrent.banned_ips.is_empty()).then(|| torrent.banned_ips.join("\n")),
            ),
            (
                "torrent.content_layout",
                torrent
                    .content_layout
                    .map(|layout| layout.as_str().to_owned()),
            ),
            (
                "torrent.incomplete_dir",
                torrent
                    .incomplete_dir
                    .as_deref()
                    .map(|dir| dir.to_string_lossy().into_owned()),
            ),
        ] {
            self.optional(key, value);
        }
    }

    pub fn bandwidth(&mut self, bandwidth: crate::proxies::Bandwidth) {
        self.bandwidth = Some(bandwidth);
    }

    pub fn commit(self, db: &SqlDatabase) -> Result<(), StateError> {
        let bandwidth = self.bandwidth;
        if let Some(limits) = bandwidth {
            limits.validate()?;
        } else if self.settings.is_empty() {
            return Ok(());
        }
        let mut values = Vec::new();
        let mut remove = Vec::new();
        // The secrets the IP filter's address links, when this saves one. Its
        // rows go with a setting that is removed.
        let mut linked = None;
        for (key, value) in self.settings {
            if key == BLOCKLIST_KEY {
                linked = value.as_deref().map(BlocklistSource::secrets);
            }
            let key = SqlArg::Text(key.to_owned());
            match value {
                Some(value) => values.extend([key, SqlArg::Text(value)]),
                None => remove.push(key),
            }
        }
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::SaveSettingsEdit, |tx| {
                let values = values.clone();
                let remove = remove.clone();
                let linked = linked.clone();
                Box::pin(async move {
                    if let Some(limits) = bandwidth {
                        crate::proxies::network_persistence::write_bandwidth(tx, limits).await?;
                    }
                    if !values.is_empty() {
                        let rows = vec!["({}, {})"; values.len() / 2].join(", ");
                        tx.execute(
                            &format!("INSERT INTO settings (key, value) VALUES {rows} ON CONFLICT(key) DO UPDATE SET value = excluded.value"),
                            &values,
                        ).await?;
                    }
                    if let Some(linked) = &linked {
                        set_links_tx(tx, BLOCKLIST_KEY, linked).await?;
                    }
                    if !remove.is_empty() {
                        let keys = vec!["{}"; remove.len()].join(", ");
                        tx.execute(&format!("DELETE FROM settings WHERE key IN ({keys})"), &remove).await?;
                    }
                    Ok(())
                })
            }).await
        })
    }
}

// Has `key`, a setting saved in `tx`, link `secrets` and no other.
async fn set_links_tx(
    tx: &mut SqlTx<'_>,
    key: &'static str,
    secrets: &[SecretId],
) -> Result<(), StateError> {
    let secrets: Vec<String> = secrets
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(SecretId::into_string)
        .collect();
    // One deleted since its name was read.
    if !secrets_exist_tx(tx, &secrets).await? {
        return Err(StateError::Refused(Refusal {
            code: RefusalCode::InvalidInput,
            reason: Some(RefusalReason::SecretUnknown),
            message: "there is no such secret to link".into(),
            params: Default::default(),
        }));
    }
    let key = SqlArg::Text(key.to_owned());
    tx.execute(
        "DELETE FROM setting_secrets WHERE setting_key = {}",
        std::slice::from_ref(&key),
    )
    .await?;
    for chunk in secrets.chunks(max_rows_for_tx(tx, 2)) {
        let rows = vec!["({}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|secret| [key.clone(), SqlArg::Text(secret.clone())])
            .collect();
        tx.execute(
            &format!("INSERT INTO setting_secrets (setting_key, secret_id) VALUES {rows}"),
            &args,
        )
        .await?;
    }
    Ok(())
}

pub trait SettingsServiceQueries {
    fn torrent_peer_limit(&self) -> Result<usize, StateError>;
    fn load_config(&self) -> Result<Config, StateError>;
    fn save_seeding_policy(&self, policy: Option<&SeedingPolicy>) -> Result<(), StateError>;
    fn save_upload_cap(&self, cap: Option<u64>) -> Result<(), StateError>;
    fn save_torrent_config(&self, torrent: &TorrentConfig) -> Result<(), StateError>;
    fn save_posting_config(&self, posting: PostingConfig) -> Result<(), StateError>;
    fn save_config(&self, config: &Config) -> Result<(), StateError>;

    // `torrent` with cross-seeding turned on or off, as it is run with then.
    // Turned on, what was stored of it when it was turned off is back.
    fn switch_cross_seeding(
        &self,
        torrent: TorrentConfig,
        enabled: bool,
    ) -> Result<TorrentConfig, StateError>;
}

impl SettingsServiceQueries for SqlDatabase {
    fn switch_cross_seeding(
        &self,
        mut torrent: TorrentConfig,
        enabled: bool,
    ) -> Result<TorrentConfig, StateError> {
        match torrent.cross_seeding {
            // Off, neither is what is stored: see `TorrentConfig::under`.
            CrossSeedingState::Off => {
                let stored = self.get_settings(vec![
                    CROSS_SEED_SEARCH_KEY.to_owned(),
                    CROSS_SEED_USENET_JOBS_KEY.to_owned(),
                ])?;
                torrent.cross_seed_search =
                    parsed_setting(&stored, CROSS_SEED_SEARCH_KEY).unwrap_or_default();
                torrent.cross_seed_usenet_jobs =
                    parsed_setting(&stored, CROSS_SEED_USENET_JOBS_KEY).unwrap_or_default();
            }
            CrossSeedingState::On | CrossSeedingState::LeftOut => {}
        }
        torrent.cross_seed_enabled = enabled;
        Ok(torrent.under(self.cross_seeding(), self.search_sources()))
    }

    // The most peers a torrent session connects to, as the saved torrent
    // settings set it.
    fn torrent_peer_limit(&self) -> Result<usize, StateError> {
        let settings: std::collections::HashMap<String, String> = self
            .list_setting_records()?
            .into_iter()
            .map(|SettingRecord { key, value }| (key, value))
            .collect();
        Ok(
            crate::torrents::sessions::session_limits(&torrent_config_from_settings(&settings))
                .connections_limit,
        )
    }

    // Load a full `Config` from the settings and servers tables.
    fn load_config(&self) -> Result<Config, StateError> {
        let settings: std::collections::HashMap<String, String> = self
            .list_setting_records()?
            .into_iter()
            .map(|SettingRecord { key, value }| (key, value))
            .collect();
        for key in RETIRED_SETTING_KEYS {
            if settings.contains_key(*key) {
                self.delete_setting(key)?;
            }
        }
        let servers = self.list_servers()?;
        let categories = self.list_categories()?;

        let data_dir = settings.get("data_dir").cloned().unwrap_or_default();
        let intermediate_dir = settings
            .get("intermediate_dir")
            .cloned()
            .or_else(|| settings.get("output_dir").cloned());
        let complete_dir = settings.get("complete_dir").cloned();
        let bandwidth = self.network_bandwidth()?;
        let propagation_delay_secs = settings
            .get("propagation_delay_secs")
            .and_then(|v| v.parse().ok());
        let cleanup_after_extract = settings
            .get("cleanup_after_extract")
            .and_then(|v| v.parse().ok());
        let delete_failed_job_files = settings
            .get("delete_failed_job_files")
            .and_then(|v| v.parse().ok());
        let history_retention_days = settings
            .get("history_retention_days")
            .and_then(|v| v.parse().ok());
        let watch_folder = WatchFolderConfig {
            mode: settings
                .get("watch_folder.mode")
                .and_then(|v| WatchFolderMode::parse(v))
                .unwrap_or_default(),
            path: settings.get("watch_folder.path").cloned(),
            poll_interval_secs: settings
                .get("watch_folder.poll_interval_secs")
                .and_then(|v| v.parse().ok())
                .unwrap_or(60),
            stability_secs: settings
                .get("watch_folder.stability_secs")
                .and_then(|v| v.parse().ok())
                .unwrap_or(3),
            category_from_subfolders: settings
                .get("watch_folder.category_from_subfolders")
                .and_then(|v| v.parse().ok())
                .unwrap_or(true),
            scanning_paused: settings
                .get("watch_folder.scanning_paused")
                .and_then(|v| v.parse().ok())
                .unwrap_or(false),
        };

        let retry = {
            let max_retries = settings
                .get("retry.max_retries")
                .and_then(|v| v.parse().ok());
            let base_delay = settings
                .get("retry.base_delay_secs")
                .and_then(|v| v.parse().ok());
            let multiplier = settings
                .get("retry.multiplier")
                .and_then(|v| v.parse().ok());
            if max_retries.is_some() || base_delay.is_some() || multiplier.is_some() {
                Some(RetryOverrides {
                    max_retries,
                    base_delay_secs: base_delay,
                    multiplier,
                })
            } else {
                None
            }
        };

        // Absent keys mean "defaults", and a partially configured table is
        // normal: an operator who only ever sets one limit should not have to
        // restate the others.
        let direct_store = {
            let bytes_setting = |key: &str| settings.get(key).and_then(|v| v.parse::<u64>().ok());
            let holds_scratch_ceiling_bytes =
                bytes_setting("direct_store.holds_scratch_ceiling_bytes");
            let holds_resident_limit_bytes =
                bytes_setting("direct_store.holds_resident_limit_bytes");
            let holds_scratch_total_bytes = bytes_setting("direct_store.holds_scratch_total_bytes");
            let holds_disk_reserve_bytes = bytes_setting("direct_store.holds_disk_reserve_bytes");
            if holds_scratch_ceiling_bytes.is_some()
                || holds_resident_limit_bytes.is_some()
                || holds_scratch_total_bytes.is_some()
                || holds_disk_reserve_bytes.is_some()
            {
                Some(DirectStoreOverrides {
                    holds_scratch_ceiling_bytes,
                    holds_resident_limit_bytes,
                    holds_scratch_total_bytes,
                    holds_disk_reserve_bytes,
                })
            } else {
                None
            }
        };

        let delivery_naming = {
            let deobfuscate_delivered_members = settings
                .get("delivery_naming.deobfuscate_delivered_members")
                .and_then(|v| v.parse().ok());
            let enable_srrdb_lookup = settings
                .get("delivery_naming.enable_srrdb_lookup")
                .and_then(|v| v.parse().ok());
            if deobfuscate_delivered_members.is_some() || enable_srrdb_lookup.is_some() {
                Some(DeliveryNamingOverrides {
                    deobfuscate_delivered_members,
                    enable_srrdb_lookup,
                })
            } else {
                None
            }
        };

        let default_duplicate_policy = DuplicatePolicy::default();
        let duplicate_policy = DuplicatePolicy {
            strict_active_or_success: setting_duplicate_action(
                &settings,
                "duplicate_policy.strict_active_or_success",
            )
            .unwrap_or(default_duplicate_policy.strict_active_or_success),
            strict_failed_or_cancelled: setting_duplicate_action(
                &settings,
                "duplicate_policy.strict_failed_or_cancelled",
            )
            .unwrap_or(default_duplicate_policy.strict_failed_or_cancelled),
            article_layout_active_or_success: setting_duplicate_action(
                &settings,
                "duplicate_policy.article_layout_active_or_success",
            )
            .unwrap_or(default_duplicate_policy.article_layout_active_or_success),
            article_layout_failed_or_cancelled: setting_duplicate_action(
                &settings,
                "duplicate_policy.article_layout_failed_or_cancelled",
            )
            .unwrap_or(default_duplicate_policy.article_layout_failed_or_cancelled),
            article_set: setting_duplicate_action(&settings, "duplicate_policy.article_set")
                .unwrap_or(default_duplicate_policy.article_set),
            normalized_name: setting_duplicate_action(
                &settings,
                "duplicate_policy.normalized_name",
            )
            .unwrap_or(default_duplicate_policy.normalized_name),
        };

        // Absent — and unparseable, from a hand-edited value — both mean "never
        // chosen", which the runtime answers with the machine's recommendation.
        let hardware_profile = settings
            .get(HARDWARE_PROFILE_SETTING)
            .and_then(|value| HardwareProfile::parse(value));

        let metrics = MetricsConfig {
            per_job_series: settings
                .get("metrics.per_job_series")
                .map_or_default(|value| PerJobSeries::from_str_or_default(value)),
        };

        let seeding = seeding_policy_from_settings(&settings);
        let upload_cap = parsed_setting(&settings, SEEDING_UPLOAD_CAP);
        let mut torrent = torrent_config_from_settings(&settings);
        // A pinned port is the one listened on; the stored one, present or
        // not, is left as it is and no port is drawn for it.
        if let Some(pin) = self.torrent_port_pin() {
            torrent.base_port = pin;
            torrent.base_port_pinned = true;
        } else if !settings.contains_key(BASE_PORT_KEY) {
            torrent.base_port = self.chosen_base_port()?;
        }
        // What is stored on stays stored; with cross-seeding off, or in a
        // build without it or search sources, it is not run by.
        let torrent = torrent.under(self.cross_seeding(), self.search_sources());

        Ok(Config {
            data_dir,
            intermediate_dir,
            complete_dir,
            servers,
            categories,
            retry,
            bandwidth,
            cleanup_after_extract,
            delete_failed_job_files,
            history_retention_days,
            propagation_delay_secs,
            max_concurrent_nzbs: settings
                .get("max_concurrent_nzbs")
                .and_then(|value| value.parse().ok()),
            watch_folder,
            duplicate_policy,
            direct_store,
            delivery_naming,
            hardware_profile,
            metrics,
            seeding,
            upload_cap,
            torrent,
            posting: PostingConfig::saved(
                parsed_setting(&settings, POSTING_ENABLED_KEY).unwrap_or(false),
            ),
            config_path: None,
        })
    }

    fn save_seeding_policy(&self, policy: Option<&SeedingPolicy>) -> Result<(), StateError> {
        let mut edit = SettingsEdit::default();
        edit.seeding(policy);
        edit.commit(self)
    }

    fn save_upload_cap(&self, cap: Option<u64>) -> Result<(), StateError> {
        let mut edit = SettingsEdit::default();
        edit.upload_cap(cap);
        edit.commit(self)
    }

    fn save_posting_config(&self, posting: PostingConfig) -> Result<(), StateError> {
        let mut edit = SettingsEdit::default();
        edit.posting(posting.enabled);
        edit.commit(self)
    }

    fn save_torrent_config(&self, torrent: &TorrentConfig) -> Result<(), StateError> {
        let mut edit = SettingsEdit::default();
        edit.torrent(torrent);
        edit.commit(self)
    }

    fn save_config(&self, config: &Config) -> Result<(), StateError> {
        self.set_setting("data_dir", &config.data_dir)?;
        if let Some(ref intermediate_dir) = config.intermediate_dir {
            self.set_setting("intermediate_dir", intermediate_dir)?;
        }
        if let Some(ref complete_dir) = config.complete_dir {
            self.set_setting("complete_dir", complete_dir)?;
        }
        self.set_network_bandwidth(&config.bandwidth)?;
        if let Some(delay) = config.propagation_delay_secs {
            self.set_setting("propagation_delay_secs", &delay.to_string())?;
        }
        if let Some(limit) = config.max_concurrent_nzbs {
            self.set_setting("max_concurrent_nzbs", &limit.to_string())?;
        }
        if let Some(cleanup) = config.cleanup_after_extract {
            self.set_setting("cleanup_after_extract", &cleanup.to_string())?;
        }
        if let Some(delete) = config.delete_failed_job_files {
            self.set_setting("delete_failed_job_files", &delete.to_string())?;
        }
        if let Some(days) = config.history_retention_days {
            self.set_setting("history_retention_days", &days.to_string())?;
        }
        self.set_setting("watch_folder.mode", config.watch_folder.mode.as_str())?;
        match config.watch_folder.normalized_path() {
            Some(path) => self.set_setting("watch_folder.path", &path)?,
            None => self.delete_setting("watch_folder.path")?,
        }
        self.set_setting(
            "watch_folder.poll_interval_secs",
            &config.watch_folder.poll_interval_secs.to_string(),
        )?;
        self.set_setting(
            "watch_folder.stability_secs",
            &config.watch_folder.stability_secs.to_string(),
        )?;
        self.set_setting(
            "watch_folder.category_from_subfolders",
            &config.watch_folder.category_from_subfolders.to_string(),
        )?;
        self.set_setting(
            "watch_folder.scanning_paused",
            &config.watch_folder.scanning_paused.to_string(),
        )?;
        self.set_setting(
            "duplicate_policy.strict_active_or_success",
            config.duplicate_policy.strict_active_or_success.as_str(),
        )?;
        self.set_setting(
            "duplicate_policy.strict_failed_or_cancelled",
            config.duplicate_policy.strict_failed_or_cancelled.as_str(),
        )?;
        self.set_setting(
            "duplicate_policy.article_layout_active_or_success",
            config
                .duplicate_policy
                .article_layout_active_or_success
                .as_str(),
        )?;
        self.set_setting(
            "duplicate_policy.article_layout_failed_or_cancelled",
            config
                .duplicate_policy
                .article_layout_failed_or_cancelled
                .as_str(),
        )?;
        self.set_setting(
            "duplicate_policy.article_set",
            config.duplicate_policy.article_set.as_str(),
        )?;
        self.set_setting(
            "duplicate_policy.normalized_name",
            config.duplicate_policy.normalized_name.as_str(),
        )?;
        if let Some(ref direct_store) = config.direct_store {
            for (key, bytes) in [
                (
                    "direct_store.holds_scratch_ceiling_bytes",
                    direct_store.holds_scratch_ceiling_bytes,
                ),
                (
                    "direct_store.holds_resident_limit_bytes",
                    direct_store.holds_resident_limit_bytes,
                ),
                (
                    "direct_store.holds_scratch_total_bytes",
                    direct_store.holds_scratch_total_bytes,
                ),
                (
                    "direct_store.holds_disk_reserve_bytes",
                    direct_store.holds_disk_reserve_bytes,
                ),
            ] {
                if let Some(bytes) = bytes {
                    self.set_setting(key, &bytes.to_string())?;
                }
            }
        }

        if let Some(ref delivery_naming) = config.delivery_naming {
            if let Some(enabled) = delivery_naming.deobfuscate_delivered_members {
                self.set_setting(
                    "delivery_naming.deobfuscate_delivered_members",
                    &enabled.to_string(),
                )?;
            }
            if let Some(enabled) = delivery_naming.enable_srrdb_lookup {
                self.set_setting("delivery_naming.enable_srrdb_lookup", &enabled.to_string())?;
            }
        }

        if let Some(ref retry) = config.retry {
            if let Some(v) = retry.max_retries {
                self.set_setting("retry.max_retries", &v.to_string())?;
            }
            if let Some(v) = retry.base_delay_secs {
                self.set_setting("retry.base_delay_secs", &v.to_string())?;
            }
            if let Some(v) = retry.multiplier {
                self.set_setting("retry.multiplier", &v.to_string())?;
            }
        }

        // Only a chosen profile is written: an absent key is what tells the
        // settings page the recommendation has not been confirmed yet.
        if let Some(profile) = config.hardware_profile {
            self.set_setting(HARDWARE_PROFILE_SETTING, profile.as_str())?;
        }

        self.set_setting(
            "metrics.per_job_series",
            config.metrics.per_job_series.as_str(),
        )?;

        self.save_seeding_policy(config.seeding.as_ref())?;
        self.save_upload_cap(config.upload_cap)?;
        self.save_torrent_config(&config.torrent)?;
        self.save_posting_config(config.posting)?;

        self.replace_servers(&config.servers)?;
        self.replace_categories(&config.categories)?;

        Ok(())
    }
}

const SEEDING_RATIO_GOAL: &str = "seeding.ratio_goal";
const SEEDING_SEED_TIME_GOAL_MINUTES: &str = "seeding.seed_time_goal_minutes";
const SEEDING_INACTIVE_GOAL_MINUTES: &str = "seeding.inactive_goal_minutes";
const SEEDING_MODE: &str = "seeding.mode";
const SEEDING_ACTION: &str = "seeding.action";
const SEEDING_SEED_TIME_COUNTING: &str = "seeding.seed_time_counting";
// The global upload cap, beside the policy and not part of it.
const SEEDING_UPLOAD_CAP: &str = "seeding.upload_cap";
const SEEDING_KEYS: [&str; 6] = [
    SEEDING_RATIO_GOAL,
    SEEDING_SEED_TIME_GOAL_MINUTES,
    SEEDING_INACTIVE_GOAL_MINUTES,
    SEEDING_MODE,
    SEEDING_ACTION,
    SEEDING_SEED_TIME_COUNTING,
];

fn parsed_setting<T: std::str::FromStr>(
    settings: &std::collections::HashMap<String, String>,
    key: &str,
) -> Option<T> {
    settings.get(key).and_then(|v| v.parse().ok())
}

// The global policy exists once any of its keys does; a saved policy always
// writes its mode and action.
fn seeding_policy_from_settings(
    settings: &std::collections::HashMap<String, String>,
) -> Option<SeedingPolicy> {
    if !SEEDING_KEYS.iter().any(|key| settings.contains_key(*key)) {
        return None;
    }
    Some(
        SeedingPolicy {
            ratio_goal: Leaf::of(parsed_setting(settings, SEEDING_RATIO_GOAL)),
            seed_time_goal_minutes: Leaf::of(parsed_setting(
                settings,
                SEEDING_SEED_TIME_GOAL_MINUTES,
            )),
            inactive_goal_minutes: Leaf::of(parsed_setting(
                settings,
                SEEDING_INACTIVE_GOAL_MINUTES,
            )),
            mode: Leaf::of(
                settings
                    .get(SEEDING_MODE)
                    .and_then(|v| SeedingGoalMode::parse(v)),
            ),
            action: Leaf::of(
                settings
                    .get(SEEDING_ACTION)
                    .and_then(|v| SeedingAction::parse(v)),
            ),
            seed_time_counting: Leaf::of(
                settings
                    .get(SEEDING_SEED_TIME_COUNTING)
                    .and_then(|v| SeedTimeCounting::parse(v)),
            ),
        }
        .at_global(),
    )
}

fn torrent_config_from_settings(
    settings: &std::collections::HashMap<String, String>,
) -> TorrentConfig {
    let defaults = TorrentConfig::default();
    TorrentConfig {
        enabled: parsed_setting(settings, "torrent.enabled").unwrap_or(defaults.enabled),
        base_port: parsed_setting(settings, BASE_PORT_KEY).unwrap_or(defaults.base_port),
        base_port_pinned: false,
        cross_seeding: defaults.cross_seeding,
        search_sources: defaults.search_sources,
        announce_port: parsed_setting(settings, "torrent.announce_port"),
        upnp: parsed_setting(settings, "torrent.upnp").unwrap_or(defaults.upnp),
        encryption: settings
            .get("torrent.encryption")
            .and_then(|v| TorrentEncryption::parse(v))
            .unwrap_or(defaults.encryption),
        max_active_downloads: parsed_setting(settings, "torrent.max_active_downloads")
            .unwrap_or(defaults.max_active_downloads),
        max_peers_total: parsed_setting(settings, "torrent.max_peers_total")
            .unwrap_or(defaults.max_peers_total),
        session_dir: settings
            .get("torrent.session_dir")
            .map(std::path::PathBuf::from),
        unpack: parsed_setting(settings, "torrent.unpack").unwrap_or(defaults.unpack),
        connections_limit: parsed_setting(settings, "torrent.connections_limit")
            .unwrap_or(defaults.connections_limit),
        unchoke_slots_limit: parsed_setting(settings, "torrent.unchoke_slots_limit")
            .unwrap_or(defaults.unchoke_slots_limit),
        connection_speed: parsed_setting(settings, "torrent.connection_speed")
            .unwrap_or(defaults.connection_speed),
        tcp_send_buffer_bytes: parsed_setting(settings, "torrent.tcp_send_buffer_bytes")
            .unwrap_or(defaults.tcp_send_buffer_bytes),
        allow_multiple_connections_per_ip: parsed_setting(
            settings,
            "torrent.allow_multiple_connections_per_ip",
        )
        .unwrap_or(defaults.allow_multiple_connections_per_ip),
        transports: PeerTransports {
            tcp: parsed_setting(settings, "torrent.peer_tcp").unwrap_or(defaults.transports.tcp),
            utp: parsed_setting(settings, "torrent.peer_utp").unwrap_or(defaults.transports.utp),
            prefer_downloading: settings
                .get("torrent.prefer_downloading")
                .and_then(|v| PeerTransport::parse(v))
                .unwrap_or(defaults.transports.prefer_downloading),
            prefer_seeding: settings
                .get("torrent.prefer_seeding")
                .and_then(|v| PeerTransport::parse(v))
                .unwrap_or(defaults.transports.prefer_seeding),
        },
        dht_bootstrap_nodes: settings
            .get("torrent.dht_bootstrap_nodes")
            .cloned()
            .unwrap_or(defaults.dht_bootstrap_nodes),
        webrtc: parsed_setting(settings, "torrent.webrtc").unwrap_or(defaults.webrtc),
        stun_server: settings
            .get("torrent.stun_server")
            .cloned()
            .unwrap_or(defaults.stun_server),
        // DHT, local discovery and peer exchange default to on.
        dht: parsed_setting(settings, "torrent.dht").unwrap_or(defaults.dht),
        lsd: parsed_setting(settings, "torrent.lsd").unwrap_or(defaults.lsd),
        pex: parsed_setting(settings, "torrent.pex").unwrap_or(defaults.pex),
        blocklist_enabled: parsed_setting(settings, "torrent.blocklist_enabled")
            .unwrap_or(defaults.blocklist_enabled),
        blocklist: settings.get(BLOCKLIST_KEY).cloned(),
        stop_tracker_timeout_secs: parsed_setting(settings, "torrent.stop_tracker_timeout_secs")
            .unwrap_or(defaults.stop_tracker_timeout_secs),
        banned_ips: settings
            .get("torrent.banned_ips")
            .map(|banned| banned.lines().map(str::to_owned).collect())
            .unwrap_or(defaults.banned_ips),
        block_privileged_ports: parsed_setting(settings, "torrent.block_privileged_ports")
            .unwrap_or(defaults.block_privileged_ports),
        filter_trackers: parsed_setting(settings, "torrent.filter_trackers")
            .unwrap_or(defaults.filter_trackers),
        ssl_enabled: parsed_setting(settings, "torrent.ssl_enabled")
            .unwrap_or(defaults.ssl_enabled),
        ssl_port: parsed_setting(settings, "torrent.ssl_port"),
        content_layout: settings
            .get("torrent.content_layout")
            .and_then(|v| ContentLayout::parse(v)),
        incomplete_dir: settings
            .get("torrent.incomplete_dir")
            .map(std::path::PathBuf::from),
        dont_count_slow_torrents: parsed_setting(settings, "torrent.dont_count_slow_torrents")
            .unwrap_or(defaults.dont_count_slow_torrents),
        slow_download_rate_kib: parsed_setting(settings, "torrent.slow_download_rate_kib")
            .unwrap_or(defaults.slow_download_rate_kib),
        slow_inactive_secs: parsed_setting(settings, "torrent.slow_inactive_secs")
            .unwrap_or(defaults.slow_inactive_secs),
        cross_seed_enabled: parsed_setting(settings, "torrent.cross_seed_enabled")
            .unwrap_or(defaults.cross_seed_enabled),
        cross_seed_match: settings
            .get("torrent.cross_seed_match")
            .and_then(|v| CrossSeedMatch::parse(v))
            .unwrap_or(defaults.cross_seed_match),
        cross_seed_search: parsed_setting(settings, CROSS_SEED_SEARCH_KEY)
            .unwrap_or(defaults.cross_seed_search),
        cross_seed_full_check: parsed_setting(settings, "torrent.cross_seed_full_check")
            .unwrap_or(defaults.cross_seed_full_check),
        cross_seed_usenet_jobs: parsed_setting(settings, CROSS_SEED_USENET_JOBS_KEY)
            .unwrap_or(defaults.cross_seed_usenet_jobs),
        cross_seed_partial_max_missing_percent: parsed_setting(
            settings,
            "torrent.cross_seed_partial_max_missing_percent",
        )
        .unwrap_or(defaults.cross_seed_partial_max_missing_percent),
        cross_seed_partial_max_missing_bytes: parsed_setting(
            settings,
            "torrent.cross_seed_partial_max_missing_bytes",
        )
        .unwrap_or(defaults.cross_seed_partial_max_missing_bytes),
        cross_seed_dry_run: parsed_setting(settings, "torrent.cross_seed_dry_run")
            .unwrap_or(defaults.cross_seed_dry_run),
    }
}

fn setting_duplicate_action(
    settings: &std::collections::HashMap<String, String>,
    key: &str,
) -> Option<DuplicateAction> {
    settings
        .get(key)
        .and_then(|value| DuplicateAction::from_persisted(value))
}

#[cfg(test)]
mod tests {
    use super::torrent_port_pin;

    #[test]
    fn an_unset_or_blank_torrent_port_pins_nothing() {
        assert_eq!(torrent_port_pin(None), Ok(None));
        assert_eq!(torrent_port_pin(Some("")), Ok(None));
        assert_eq!(torrent_port_pin(Some("  ")), Ok(None));
    }

    #[test]
    fn a_torrent_port_pins_the_port_it_names() {
        assert_eq!(torrent_port_pin(Some("51413")), Ok(Some(51_413)));
        assert_eq!(torrent_port_pin(Some(" 6881 ")), Ok(Some(6881)));
        assert_eq!(torrent_port_pin(Some("0")), Ok(Some(0)));
        assert_eq!(torrent_port_pin(Some("65535")), Ok(Some(65_535)));
    }

    // A stored `torrent.encryption` row reads by its text, and an unknown text
    // as the default.
    #[test]
    fn a_stored_encryption_reads_by_its_text() {
        use super::TorrentEncryption;
        for (stored, read) in [
            ("allowed", TorrentEncryption::Allowed),
            ("preferred", TorrentEncryption::Preferred),
            ("require", TorrentEncryption::Require),
            ("disabled", TorrentEncryption::Disabled),
            ("strict", TorrentEncryption::Allowed),
        ] {
            let settings = std::collections::HashMap::from([(
                "torrent.encryption".to_owned(),
                stored.to_owned(),
            )]);
            assert_eq!(
                super::torrent_config_from_settings(&settings).encryption,
                read,
                "{stored}"
            );
        }
        for written in [
            TorrentEncryption::Allowed,
            TorrentEncryption::Preferred,
            TorrentEncryption::Require,
            TorrentEncryption::Disabled,
        ] {
            assert_eq!(TorrentEncryption::parse(written.as_str()), Some(written));
        }
    }

    #[test]
    fn a_torrent_port_that_is_not_a_port_is_refused() {
        for value in ["65536", "-1", "port", "6881a", "1.5"] {
            let error = torrent_port_pin(Some(value)).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("WEAVER_TORRENT_PORT must be a port from 0 to 65535, not {value:?}")
            );
        }
    }
}
