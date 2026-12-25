// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
#[cfg(any(windows, target_os = "macos", target_os = "linux"))]
use weaver_server_disk::store::{Disk, Location};

pub(crate) const DEFAULT_CONFIG_FILE: &str = "weaver.toml";
pub(crate) const DEFAULT_SERVE_PORT: u16 = 9090;
pub(crate) const DEFAULT_SERVE_BASE_URL: &str = "/";

#[derive(Parser)]
#[command(
    name = "weaver",
    about = "Usenet binary downloader",
    version = env!("CARGO_PKG_VERSION")
)]
pub(crate) struct Cli {
    /// Path to configuration file.
    #[arg(short, long)]
    pub(crate) config: Option<PathBuf>,

    /// Write service logs to the given file.
    ///
    /// Also settable with WEAVER_LOG_FILE.
    #[arg(long, value_name = "PATH", global = true)]
    pub(crate) log_file: Option<PathBuf>,

    /// Log record format for stdout and the log file: `json` (the default) or
    /// `text`.
    ///
    /// Also settable with WEAVER_LOG_FORMAT. The in-app log viewer shows the
    /// same lines whichever is chosen. Colouring is controlled separately by
    /// WEAVER_LOG_COLOR (`auto`, `always`, `never`; `auto` colours only an
    /// interactive terminal and honours NO_COLOR), and the default log level is
    /// INFO unless RUST_LOG says otherwise.
    #[arg(long, value_name = "FORMAT", global = true)]
    pub(crate) log_format: Option<String>,

    /// Start without a pre-migration backup, accepting loss of the rollback copy.
    #[arg(long, global = true)]
    pub(crate) skip_upgrade_backup: bool,

    /// Refuse database migration if the pre-upgrade backup fails.
    /// Also settable with WEAVER_REQUIRE_UPGRADE_BACKUP=true (or 1).
    #[arg(long, global = true, conflicts_with = "skip_upgrade_backup")]
    pub(crate) require_upgrade_backup: bool,

    /// Disable automatic backups and discard their stored password to recover corrupt settings.
    #[arg(long, global = true, requires = "skip_upgrade_backup")]
    pub(crate) reset_automatic_backup_settings: bool,

    #[command(subcommand)]
    pub(crate) command: Option<Command>,
}

impl Cli {
    pub(crate) fn resolved_config_path(&self) -> PathBuf {
        self.config
            .clone()
            .unwrap_or_else(default_implicit_config_path)
    }

    pub(crate) fn implicit_download_root(&self, config_path: &std::path::Path) -> Option<PathBuf> {
        #[cfg(target_os = "macos")]
        if self.config.is_none() && config_path != std::path::Path::new(DEFAULT_CONFIG_FILE) {
            return std::env::var_os("HOME")
                .map(PathBuf::from)
                .filter(|home| home.is_absolute())
                .map(|home| home.join("Downloads"));
        }
        #[cfg(not(target_os = "macos"))]
        let _ = config_path;
        None
    }
}

// Whether the working directory has `name`.
#[cfg(any(windows, target_os = "macos", target_os = "linux"))]
fn is_there(name: &str) -> bool {
    Disk::local()
        .exists_blocking(&Location::local(name))
        .unwrap_or(false)
}

fn default_implicit_config_path() -> PathBuf {
    #[cfg(windows)]
    {
        windows_implicit_config_path(
            is_there(DEFAULT_CONFIG_FILE),
            is_there("weaver.db"),
            std::env::var_os("LOCALAPPDATA").map(PathBuf::from),
            std::env::var_os("APPDATA").map(PathBuf::from),
        )
    }

    #[cfg(target_os = "macos")]
    {
        macos_implicit_config_path(
            is_there(DEFAULT_CONFIG_FILE),
            is_there("weaver.db"),
            std::env::var_os("HOME").map(PathBuf::from),
        )
    }

    #[cfg(target_os = "linux")]
    {
        linux_implicit_config_path(
            is_there(DEFAULT_CONFIG_FILE),
            is_there("weaver.db"),
            std::env::var_os("XDG_DATA_HOME").map(PathBuf::from),
            std::env::var_os("HOME").map(PathBuf::from),
        )
    }

    #[cfg(not(any(windows, target_os = "macos", target_os = "linux")))]
    {
        PathBuf::from(DEFAULT_CONFIG_FILE)
    }
}

#[cfg(any(target_os = "linux", test))]
fn linux_implicit_config_path(
    local_config_exists: bool,
    local_db_exists: bool,
    xdg_data_home: Option<PathBuf>,
    home: Option<PathBuf>,
) -> PathBuf {
    if local_config_exists || local_db_exists {
        return PathBuf::from(DEFAULT_CONFIG_FILE);
    }
    // XDG paths must be absolute; an empty or relative value uses the fallback.
    xdg_data_home
        .filter(|base| base.is_absolute())
        .or_else(|| {
            home.filter(|home| home.is_absolute())
                .map(|home| home.join(".local/share"))
        })
        .map(|base| base.join("weaver"))
        .unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG_FILE))
}

#[cfg(any(target_os = "macos", test))]
fn macos_implicit_config_path(
    local_config_exists: bool,
    local_db_exists: bool,
    home: Option<PathBuf>,
) -> PathBuf {
    if local_config_exists || local_db_exists {
        return PathBuf::from(DEFAULT_CONFIG_FILE);
    }
    home.filter(|home| home.is_absolute())
        .map(|home| home.join("Library/Application Support/ScryerMedia/Weaver"))
        .unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG_FILE))
}

#[cfg(windows)]
fn windows_implicit_config_path(
    local_config_exists: bool,
    local_db_exists: bool,
    local_app_data: Option<PathBuf>,
    app_data: Option<PathBuf>,
) -> PathBuf {
    if local_config_exists || local_db_exists {
        return PathBuf::from(DEFAULT_CONFIG_FILE);
    }

    if let Some(base) = local_app_data {
        return base.join("weaver");
    }

    if let Some(base) = app_data {
        return base.join("weaver");
    }

    PathBuf::from(DEFAULT_CONFIG_FILE)
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Download an NZB file.
    Download {
        /// Path to the NZB file.
        nzb: PathBuf,

        /// Output directory (overrides config).
        #[arg(short, long)]
        output: Option<PathBuf>,

        /// Password for encrypted archive contents in the submitted NZB.
        #[arg(long, value_name = "PASSWORD")]
        password: Option<String>,

        /// Write an immutable JSON terminal-status report after completion.
        #[arg(long, value_name = "PATH")]
        report: Option<PathBuf>,

        /// Wait up to 30 seconds for this file after writing --report.
        #[arg(long, value_name = "PATH", requires = "report")]
        report_ack: Option<PathBuf>,

        /// Bypass semantic duplicate blocking for this submission.
        #[arg(long)]
        force: bool,
    },

    /// Start the HTTP server with GraphQL API.
    Serve {
        /// Port to listen on (default: 9090).
        #[arg(short, long, default_value_t = DEFAULT_SERVE_PORT)]
        port: u16,

        /// Base URL path for reverse proxy hosting (e.g. "/weaver").
        #[arg(long, default_value = DEFAULT_SERVE_BASE_URL)]
        base_url: String,
    },

    /// Local PAR2 verification and repair.
    Par2 {
        #[command(subcommand)]
        command: Par2Command,
    },

    /// NZB inspection: offline, or a running server's job report.
    Nzb {
        #[command(subcommand)]
        command: NzbCommand,
    },

    /// Torrent inspection, offline.
    Torrent {
        #[command(subcommand)]
        command: TorrentCommand,
    },
}

impl Command {
    pub(crate) fn default_serve() -> Self {
        Self::Serve {
            port: DEFAULT_SERVE_PORT,
            base_url: DEFAULT_SERVE_BASE_URL.to_string(),
        }
    }

    // Whether the command opens the database, and so may migrate it. Every
    // such command takes the pre-migration backup first: a one-shot download
    // on an upgraded install migrates the schema just as a server start does.
    pub(crate) fn opens_database(&self) -> bool {
        match self {
            Self::Download { .. } | Self::Serve { .. } => true,
            Self::Par2 { .. } | Self::Nzb { .. } | Self::Torrent { .. } => false,
        }
    }
}

#[derive(Args, Clone)]
pub(crate) struct Par2Args {
    /// PAR2 index/volume file, or a directory containing PAR2 files.
    #[arg(value_name = "PAR2")]
    pub(crate) input: PathBuf,

    /// Primary directory for reading and writing repaired files.
    #[arg(short = 'C', long, value_name = "DIR")]
    pub(crate) working_dir: Option<PathBuf>,

    /// Additional directories to search for data files.
    #[arg(value_name = "SEARCH_DIR")]
    pub(crate) search_dirs: Vec<PathBuf>,
}

#[derive(Subcommand, Clone)]
pub(crate) enum Par2Command {
    /// Verify files against a PAR2 set.
    #[command(alias = "v")]
    Verify(Par2Args),

    /// Repair files using a PAR2 set.
    #[command(alias = "r")]
    Repair {
        #[command(flatten)]
        args: Par2Args,
    },
}

#[derive(Subcommand, Clone)]
pub(crate) enum NzbCommand {
    /// Print a report on an NZB that is safe to paste in public: its shape,
    /// layout and red flags, with no names, groups, posters or message IDs.
    Analyze {
        /// The .nzb file, optionally gzip- or zstd-compressed.
        #[arg(value_name = "NZB")]
        file: PathBuf,

        /// Print the report as JSON instead of text.
        #[arg(long)]
        json: bool,
    },

    /// Print a running server's support report for one of its jobs: the NZB
    /// report plus how the job went, with the same redaction.
    ///
    /// The API key is read from WEAVER_API_KEY, or from the file named by
    /// WEAVER_API_KEY_FILE, so it never appears in the process list.
    Report {
        /// The job's ID, as shown in the web UI.
        #[arg(value_name = "JOB_ID")]
        job_id: u32,

        /// The server's address, including any base URL path. Defaults to
        /// WEAVER_URL, then to the local server on its default port.
        #[arg(long, value_name = "URL")]
        url: Option<String>,

        /// Print the report as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Clone)]
pub(crate) enum TorrentCommand {
    /// Print a report on a .torrent file or a magnet link that is safe to
    /// paste in public: its shape, layout, trackers and red flags, with no
    /// names, paths, comments, infohashes or tracker passkeys.
    Analyze {
        /// The .torrent file, or a magnet link.
        #[arg(value_name = "TORRENT_OR_MAGNET")]
        source: String,

        /// Print the report as JSON instead of text.
        #[arg(long)]
        json: bool,
    },
}

// Where `weaver nzb report` looks when neither --url nor WEAVER_URL says.
pub(crate) const DEFAULT_REPORT_URL: &str = "http://127.0.0.1:9090";

pub(crate) fn upgrade_backup_required(flag: bool, env: Option<&str>) -> bool {
    flag || env.is_some_and(|value| value == "1" || value.eq_ignore_ascii_case("true"))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use weaver_server_core::settings::service::SettingsServiceQueries;

    use clap::{Parser, error::ErrorKind};

    use super::{Cli, Command, DEFAULT_CONFIG_FILE, NzbCommand, TorrentCommand};

    #[test]
    fn skipping_upgrade_backup_requires_an_explicit_flag() {
        assert!(!Cli::parse_from(["weaver"]).skip_upgrade_backup);
        assert!(Cli::parse_from(["weaver", "--skip-upgrade-backup"]).skip_upgrade_backup);
        assert!(Cli::parse_from(["weaver", "serve", "--skip-upgrade-backup"]).skip_upgrade_backup);
    }

    #[test]
    fn requiring_upgrade_backup_is_opt_in() {
        assert!(!Cli::parse_from(["weaver"]).require_upgrade_backup);
        assert!(Cli::parse_from(["weaver", "--require-upgrade-backup"]).require_upgrade_backup);
        assert!(
            Cli::try_parse_from([
                "weaver",
                "--require-upgrade-backup",
                "--skip-upgrade-backup"
            ])
            .is_err()
        );
        assert!(super::upgrade_backup_required(false, Some("true")));
        assert!(super::upgrade_backup_required(false, Some("1")));
        assert!(!super::upgrade_backup_required(false, Some("false")));
        assert!(!super::upgrade_backup_required(false, None));
        assert!(super::upgrade_backup_required(true, Some("false")));
    }

    #[test]
    fn every_command_that_opens_the_database_takes_the_upgrade_backup() {
        let command = |args: &[&str]| {
            Cli::parse_from(args)
                .command
                .unwrap_or_else(Command::default_serve)
        };
        assert!(command(&["weaver"]).opens_database());
        assert!(command(&["weaver", "serve"]).opens_database());
        assert!(command(&["weaver", "download", "fixture.nzb"]).opens_database());
        assert!(!command(&["weaver", "nzb", "analyze", "set.nzb"]).opens_database());
        assert!(!command(&["weaver", "torrent", "analyze", "set.torrent"]).opens_database());
        assert!(!command(&["weaver", "par2", "verify", "set.par2"]).opens_database());

        let cli = Cli::parse_from(["weaver", "--require-upgrade-backup", "download", "a.nzb"]);
        assert!(cli.require_upgrade_backup);
        assert!(cli.command.expect("download command").opens_database());
    }

    #[test]
    fn automatic_backup_reset_requires_an_explicit_rollback_waiver() {
        assert!(!Cli::parse_from(["weaver"]).reset_automatic_backup_settings);
        assert!(Cli::try_parse_from(["weaver", "--reset-automatic-backup-settings"]).is_err());
        let cli = Cli::parse_from([
            "weaver",
            "serve",
            "--skip-upgrade-backup",
            "--reset-automatic-backup-settings",
        ]);
        assert!(cli.reset_automatic_backup_settings);
        assert!(cli.skip_upgrade_backup);
    }

    #[test]
    fn version_flag_reports_the_package_version() {
        let error = match Cli::try_parse_from(["weaver", "--version"]) {
            Err(error) => error,
            Ok(_) => panic!("version exits"),
        };

        assert_eq!(error.kind(), ErrorKind::DisplayVersion);
        assert!(error.to_string().contains(env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn argless_invocation_defaults_to_serve() {
        let cli = Cli::parse_from(["weaver"]);

        match cli.command.unwrap_or_else(Command::default_serve) {
            Command::Serve { port, base_url } => {
                assert_eq!(port, 9090);
                assert_eq!(base_url, "/");
            }
            _ => panic!("argless invocation should default to serve"),
        }
    }

    #[test]
    fn explicit_serve_arguments_are_preserved() {
        let cli = Cli::parse_from(["weaver", "serve", "--port", "9191", "--base-url", "/weaver"]);

        match cli.command.unwrap_or_else(Command::default_serve) {
            Command::Serve { port, base_url } => {
                assert_eq!(port, 9191);
                assert_eq!(base_url, "/weaver");
            }
            _ => panic!("explicit serve invocation should parse as serve"),
        }
    }

    #[test]
    fn explicit_config_path_is_preserved() {
        let cli = Cli::parse_from(["weaver", "--config", "custom-weaver.toml"]);

        assert_eq!(
            cli.resolved_config_path(),
            PathBuf::from("custom-weaver.toml")
        );
    }

    #[test]
    fn standalone_download_password_and_report_are_preserved() {
        let cli = Cli::parse_from([
            "weaver",
            "download",
            "fixture.nzb",
            "--password",
            "fixture-password",
            "--report",
            "result.json",
            "--report-ack",
            "result.ack",
        ]);

        match cli.command.expect("download command") {
            Command::Download {
                nzb,
                password,
                report,
                report_ack,
                ..
            } => {
                assert_eq!(nzb, PathBuf::from("fixture.nzb"));
                assert_eq!(password.as_deref(), Some("fixture-password"));
                assert_eq!(report, Some(PathBuf::from("result.json")));
                assert_eq!(report_ack, Some(PathBuf::from("result.ack")));
            }
            _ => panic!("download arguments should parse as a download command"),
        }
    }

    #[cfg(not(any(windows, target_os = "macos", target_os = "linux")))]
    #[test]
    fn implicit_other_platform_config_path_stays_current_directory_toml() {
        let cli = Cli::parse_from(["weaver"]);

        assert_eq!(
            cli.resolved_config_path(),
            PathBuf::from(DEFAULT_CONFIG_FILE)
        );
    }

    #[test]
    fn linux_fresh_profile_prefers_absolute_xdg_data_home() {
        let root = tempfile::tempdir().unwrap();
        let xdg = root.path().join("custom-data");
        for home in [None, Some(root.path().join("home"))] {
            assert_eq!(
                super::linux_implicit_config_path(false, false, Some(xdg.clone()), home),
                xdg.join("weaver"),
            );
        }
        assert!(!xdg.exists());
    }

    #[test]
    fn linux_unset_or_invalid_xdg_uses_home_local_share() {
        let home = tempfile::tempdir().unwrap();
        for xdg in [None, Some(PathBuf::new()), Some(PathBuf::from("relative"))] {
            assert_eq!(
                super::linux_implicit_config_path(false, false, xdg, Some(home.path().into())),
                home.path().join(".local/share/weaver"),
            );
        }
    }

    #[test]
    fn linux_local_profiles_take_precedence_over_xdg() {
        let root = tempfile::tempdir().unwrap();
        for (config_exists, db_exists) in [(true, false), (false, true), (true, true)] {
            assert_eq!(
                super::linux_implicit_config_path(
                    config_exists,
                    db_exists,
                    Some(root.path().join("xdg")),
                    Some(root.path().join("home")),
                ),
                PathBuf::from(DEFAULT_CONFIG_FILE),
            );
        }
    }

    #[test]
    fn linux_without_an_absolute_data_root_keeps_legacy_fallback() {
        for home in [None, Some(PathBuf::new()), Some(PathBuf::from("relative"))] {
            assert_eq!(
                super::linux_implicit_config_path(false, false, None, home),
                PathBuf::from(DEFAULT_CONFIG_FILE),
            );
        }
    }

    #[test]
    fn linux_default_profile_keeps_database_and_downloads_beneath_data_root() {
        use weaver_server_core::persistence::setup::{
            default_data_dir_for_config_path, resolve_database_paths,
        };
        let home = tempfile::tempdir().unwrap();
        let profile =
            super::linux_implicit_config_path(false, false, None, Some(home.path().into()));
        let (database, toml) = resolve_database_paths(&profile);
        assert_eq!(database, home.path().join(".local/share/weaver/weaver.db"));
        assert_eq!(toml, None);
        assert_eq!(default_data_dir_for_config_path(&profile), profile);
        let db = weaver_server_core::Database::open_in_memory().unwrap();
        let mut config = db.load_config().unwrap();
        crate::bootstrap::default_data_dir_from_config_path(&profile, &mut config);
        assert_eq!(
            PathBuf::from(config.intermediate_dir()),
            profile.join("intermediate")
        );
        assert_eq!(
            PathBuf::from(config.complete_dir()),
            profile.join("complete")
        );
        assert!(!profile.exists());
    }

    #[test]
    fn macos_fresh_profile_uses_application_support() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(
            super::macos_implicit_config_path(false, false, Some(home.path().to_path_buf())),
            home.path()
                .join("Library/Application Support/ScryerMedia/Weaver"),
        );
    }

    #[test]
    fn macos_preserves_each_kind_of_local_profile() {
        let home = tempfile::tempdir().unwrap();
        for (config_exists, db_exists) in [(true, false), (false, true), (true, true)] {
            assert_eq!(
                super::macos_implicit_config_path(
                    config_exists,
                    db_exists,
                    Some(home.path().to_path_buf()),
                ),
                PathBuf::from(DEFAULT_CONFIG_FILE),
            );
        }
    }

    #[test]
    fn macos_without_absolute_home_keeps_legacy_fallback() {
        for home in [None, Some(PathBuf::new()), Some(PathBuf::from("relative"))] {
            assert_eq!(
                super::macos_implicit_config_path(false, false, home),
                PathBuf::from(DEFAULT_CONFIG_FILE),
            );
        }
    }

    #[test]
    fn explicit_profiles_never_select_platform_download_defaults() {
        for path in ["custom-weaver.toml", "custom-profile"] {
            let cli = Cli::parse_from(["weaver", "--config", path]);
            assert_eq!(cli.resolved_config_path(), PathBuf::from(path));
            assert_eq!(
                cli.implicit_download_root(&cli.resolved_config_path()),
                None
            );
        }
        let cli = Cli::parse_from(["weaver"]);
        assert_eq!(
            cli.implicit_download_root(std::path::Path::new(DEFAULT_CONFIG_FILE)),
            None
        );
    }

    #[cfg(windows)]
    #[test]
    fn implicit_windows_config_prefers_existing_current_directory_state() {
        assert_eq!(
            super::windows_implicit_config_path(
                true,
                false,
                Some(PathBuf::from("LocalAppData")),
                None,
            ),
            PathBuf::from(DEFAULT_CONFIG_FILE),
        );
        assert_eq!(
            super::windows_implicit_config_path(
                false,
                true,
                Some(PathBuf::from("LocalAppData")),
                None,
            ),
            PathBuf::from(DEFAULT_CONFIG_FILE),
        );
    }

    #[cfg(windows)]
    #[test]
    fn implicit_windows_config_uses_writable_app_data_for_new_portable_installs() {
        assert_eq!(
            super::windows_implicit_config_path(
                false,
                false,
                Some(PathBuf::from("LocalAppData")),
                Some(PathBuf::from("RoamingAppData")),
            ),
            PathBuf::from("LocalAppData").join("weaver"),
        );
        assert_eq!(
            super::windows_implicit_config_path(
                false,
                false,
                None,
                Some(PathBuf::from("RoamingAppData")),
            ),
            PathBuf::from("RoamingAppData").join("weaver"),
        );
    }

    #[test]
    fn nzb_analyze_takes_a_file_and_an_optional_json_flag() {
        let Some(Command::Nzb {
            command: NzbCommand::Analyze { file, json },
        }) = Cli::parse_from(["weaver", "nzb", "analyze", "set.nzb.gz", "--json"]).command
        else {
            panic!("expected nzb analyze");
        };
        assert_eq!(file, PathBuf::from("set.nzb.gz"));
        assert!(json);
        assert!(Cli::try_parse_from(["weaver", "nzb", "analyze"]).is_err());
    }

    #[test]
    fn torrent_analyze_takes_a_file_or_a_magnet_and_an_optional_json_flag() {
        let Some(Command::Torrent {
            command: TorrentCommand::Analyze { source, json },
        }) = Cli::parse_from([
            "weaver",
            "torrent",
            "analyze",
            "magnet:?xt=urn:btih:00",
            "--json",
        ])
        .command
        else {
            panic!("expected torrent analyze");
        };
        assert_eq!(source, "magnet:?xt=urn:btih:00");
        assert!(json);
        assert!(Cli::try_parse_from(["weaver", "torrent", "analyze"]).is_err());
    }

    #[test]
    fn nzb_report_takes_a_job_id_and_an_optional_url() {
        let Some(Command::Nzb {
            command: NzbCommand::Report { job_id, url, json },
        }) = Cli::parse_from(["weaver", "nzb", "report", "42"]).command
        else {
            panic!("expected nzb report");
        };
        assert_eq!(job_id, 42);
        assert_eq!(url, None);
        assert!(!json);
        let Some(Command::Nzb {
            command: NzbCommand::Report { url, json, .. },
        }) = Cli::parse_from([
            "weaver",
            "nzb",
            "report",
            "7",
            "--url",
            "http://192.0.2.10:9090/weaver",
            "--json",
        ])
        .command
        else {
            panic!("expected nzb report");
        };
        assert_eq!(url.as_deref(), Some("http://192.0.2.10:9090/weaver"));
        assert!(json);
        assert!(Cli::try_parse_from(["weaver", "nzb", "report"]).is_err());
        assert!(Cli::try_parse_from(["weaver", "nzb", "report", "not-a-job"]).is_err());
    }
}
