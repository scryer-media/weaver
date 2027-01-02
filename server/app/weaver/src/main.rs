// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

// Windows and everything else get different allocators, so the module that
// `allocator` names differs by target; both define the same three items.
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
use weaver_server_core::settings::service::SettingsServiceQueries;
#[cfg(target_os = "windows")]
#[path = "allocator_mimalloc.rs"]
mod allocator;
#[cfg(not(target_os = "windows"))]
#[path = "allocator_jemalloc.rs"]
mod allocator;
mod android_host;
mod application_upgrade_helper;
mod args;
mod bootstrap;
// The server→wrapper relaunch signal. Both binaries compile the same file, so
// the two halves of the protocol cannot drift apart.
mod bundle_relaunch;
mod commands;
// std's file copy without the raw system call old Android releases forbid.
#[cfg(target_os = "android")]
mod copy_file_range;
#[cfg(windows)]
mod crash_dump;
// The proof the desktop wrapper asks the server it started for. Both binaries
// compile the same file, for the same reason.
mod desktop_proof;
mod heartbeat;
mod http;
mod job_debug_layer;
mod logging;
// The static x86_64 musl build's memmove; tests check it on any x86_64.
#[cfg(all(
    target_arch = "x86_64",
    any(test, all(target_os = "linux", target_env = "musl"))
))]
mod memmove;
mod restart;
mod shutdown;
mod slow_statement_layer;
#[cfg(windows)]
mod tray_ipc;
mod usage;
// The startup registration the tray owns and the upgrade helper restores; the
// helper runs from a copy of this binary, so this binary carries it too.
#[cfg(windows)]
mod windows_startup;
mod wiring;

use std::io::IsTerminal;
use std::path::{Path, PathBuf};

use clap::Parser;
use tracing::error;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, Registry};

use crate::args::{Cli, Command};
use crate::logging::{JsonRecord, JsonSpanFields, LogColor, LogFormat};
use weaver_server_core::settings::model::{CrossSeeding, I2pBrowsing, RssFeeds, SearchSources};
use weaver_server_disk::store::Location;

// Whether this build has cross-seeding: the one place the feature is read. It
// is handed to the database before the settings first load.
const CROSS_SEEDING: CrossSeeding = if cfg!(feature = "cross-seed") {
    CrossSeeding::Built
} else {
    CrossSeeding::LeftOut
};

// The same of RSS feeds, of search sources and of browsing I2P sites.
const RSS_FEEDS: RssFeeds = if cfg!(feature = "rss") {
    RssFeeds::Built
} else {
    RssFeeds::LeftOut
};
const SEARCH_SOURCES: SearchSources = if cfg!(feature = "search") {
    SearchSources::Built
} else {
    SearchSources::LeftOut
};
const I2P_BROWSING: I2pBrowsing = if cfg!(feature = "i2p-browsing") {
    I2pBrowsing::Built
} else {
    I2pBrowsing::LeftOut
};

const LOG_FILE_ENV: &str = "WEAVER_LOG_FILE";
const DOTENV_FILE: &str = ".env";

// The platform allocators this binary would otherwise get are the wrong shape
// for the pipeline's cross-thread article buffers: musl's serializes threaded
// allocation heavily (measured −18% CPU on the container download benchmark
// when replaced) and the Windows system heap has the same reputation. Every
// target therefore installs a chosen one — jemalloc, or mimalloc on Windows,
// which jemalloc does not support.
#[global_allocator]
static GLOBAL_ALLOC: allocator::ProcessAllocator = allocator::PROCESS_ALLOCATOR;

fn main() {
    // SQLite takes its allocator only before it is first used.
    #[cfg(any(target_os = "macos", target_os = "android"))]
    allocator::route_sqlite_allocations();

    // The Windows upgrade helper is this binary run with `--upgrade-helper`: it
    // replaces the installation the server it was copied from is still holding
    // open. Checked before anything else, because a helper must never start a
    // server, read a config, or touch the database.
    match application_upgrade_helper::maybe_run_upgrade_helper() {
        Ok(true) => return,
        Ok(false) => {}
        Err(error) => {
            eprintln!("upgrade helper failed: {error}");
            std::process::exit(1);
        }
    }
    // A server started by a process that interrupted another console server
    // inherits the ignore-Ctrl+C flag, and must clear it to stay stoppable.
    // The helper above keeps it: it sends those interrupts itself.
    #[cfg(windows)]
    {
        // SAFETY: A null handler with FALSE only clears this process's flag.
        unsafe { windows_sys::Win32::System::Console::SetConsoleCtrlHandler(None, 0) };
    }
    if let Some(code) =
        weaver_server_core::post_processing::runner::maybe_run_supervisor_from_process_args()
    {
        std::process::exit(code);
    }
    if let Err(error) = load_cwd_dotenv() {
        eprintln!("failed to load {DOTENV_FILE}: {error}");
        std::process::exit(1);
    }
    #[cfg(target_os = "android")]
    if let Err(error) = weaver_server_core::proxies::android_tls::load() {
        eprintln!("Cannot load Android trust store: {error}");
        std::process::exit(1);
    }

    // GUI launchers on macOS commonly hand children a 256-descriptor soft
    // limit despite a much higher hard limit. A large PAR2 set plus ordinary
    // NNTP and direct-store handles can exceed that without leaking anything.
    let _ = weaver_server_core::runtime::resource_limits::raise_open_file_limit();

    // Rayon's global pool runs the archive engines' data-parallel loops. Give
    // its workers the same 8 MiB the tokio threads get below: under this
    // binary's LTO profile the optimizer inlines a `par_iter` closure into
    // rayon's recursive splitting helper, so a closure with a few tens of KiB
    // of locals is multiplied by the recursion depth — a RAR3 recovery-volume
    // restore aborted the whole server that way on a default 2 MiB worker.
    // The stack is reserved, not committed, so this costs nothing at rest.
    // Ignoring the error is deliberate: it only says a pool already exists.
    let _ = rayon::ThreadPoolBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .thread_name(|index| format!("weaver-rayon-{index}"))
        .build_global();

    // A parked download lane holds the pages freed by the decode and writer
    // threads on its own allocator heap until it allocates again, and a job
    // that has just finished holds a whole job's worth of recycled article
    // pages that nothing is going to ask for again. Both boundaries release
    // explicitly rather than waiting on the allocator's purge clock; this
    // installs the allocator half of both, before any pipeline thread exists.
    {
        weaver_server_core::runtime::thread_release::install_idle_thread_release(
            allocator::collect_idle_thread,
        );
        weaver_server_core::runtime::thread_release::install_job_completion_release(
            allocator::collect_after_job,
        );
        weaver_server_core::runtime::thread_release::install_lane_thread_start(
            allocator::bind_lane_thread,
        );
    }

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all().thread_stack_size(8 * 1024 * 1024); // 8 MB - pipeline futures are large
    weaver_server_core::runtime::affinity::install_tokio_worker_affinity(&mut builder);

    let runtime = builder.build().expect("failed to build tokio runtime");

    runtime.block_on(async_main());
}

async fn async_main() {
    let cli = Cli::parse();
    let config_path = cli.resolved_config_path();
    let implicit_download_root = cli.implicit_download_root(&config_path);
    let Cli {
        log_file: log_file_override,
        log_format: log_format_override,
        skip_upgrade_backup,
        require_upgrade_backup,
        reset_automatic_backup_settings,
        command,
        ..
    } = cli;
    let log_format = LogFormat::resolve(
        log_format_override.as_deref(),
        std::env::var_os(logging::LOG_FORMAT_ENV).as_ref(),
    );
    // On Android the app reads the host channel's lines from the same
    // stdout: a JSON record keeps any text inside it on its own line.
    #[cfg(target_os = "android")]
    let log_format = {
        let _ = log_format;
        LogFormat::Json
    };
    logging::set_console_format(log_format);
    let log_color = LogColor::resolve(std::env::var_os(logging::LOG_COLOR_ENV).as_ref());
    let stdout_ansi = log_color.should_colour(
        std::io::stdout().is_terminal(),
        std::env::var_os("NO_COLOR").is_some(),
    );
    let command = command.unwrap_or_else(Command::default_serve);
    // Ahead of logging, so stdout carries the report alone and can be piped.
    if let Command::Nzb { command } = command {
        std::process::exit(commands::nzb::run(command).await);
    }
    if let Command::Torrent { command } = command {
        std::process::exit(commands::torrent::run(command));
    }

    let log_ring_buffer =
        weaver_server_core::runtime::log_buffer::LogRingBuffer::with_default_capacity();
    // The ring buffer behind the web log viewer always holds JSON records,
    // whatever stdout is set to: the viewer draws each line from its record
    // and shows the record itself on selection.
    let buffer_layer = tracing_subscriber::fmt::layer()
        .fmt_fields(JsonSpanFields)
        .event_format(JsonRecord)
        .with_writer(LogBufferWriter(log_ring_buffer.clone()))
        .with_ansi(false);
    let env_log_file = std::env::var_os(LOG_FILE_ENV).map(PathBuf::from);
    let log_file_config = resolve_log_file_config(
        log_file_override.as_deref(),
        env_log_file.as_deref(),
        default_windows_log_file_path(),
    );
    let log_policy = weaver_server_core::runtime::log_file::LogFilePolicy::from_env()
        .unwrap_or_else(|error| {
            eprintln!("{error}");
            std::process::exit(1)
        });
    // Every sink's guard, dropped before any exit so each drains within its
    // shutdown bound.
    let mut log_guards = Some(Vec::new());
    let log_file_writer = match log_file_config.as_ref() {
        Some(config) => {
            match weaver_server_core::runtime::log_file::open_log_delivery(
                &config.path,
                log_policy,
                "file",
            ) {
                Ok((writer, guard)) => {
                    log_guards.get_or_insert_default().push(guard);
                    // Record the path the resolution above actually picked, so
                    // the diagnostics package copies the real log files rather
                    // than re-deriving the rules and guessing.
                    weaver_server_core::runtime::log_buffer::set_log_file_path(config.path.clone());
                    Some(writer)
                }
                Err(error) if config.explicit => {
                    eprintln!(
                        "failed to open Weaver log file at {}: {error}",
                        config.path.display()
                    );
                    drop(log_guards.take());
                    std::process::exit(1);
                }
                Err(error) => {
                    eprintln!(
                        "warning: failed to open default Weaver log file at {}: {error}; continuing with console and in-app logs",
                        config.path.display()
                    );
                    None
                }
            }
        }
        None => None,
    };
    let stdout = match logging::open_stdout_delivery() {
        Ok((writer, guard)) => {
            log_guards.get_or_insert_default().push(guard);
            writer
        }
        Err(error) => {
            eprintln!("failed to start Weaver's console log writer: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
    };
    let mut layers: Vec<Box<dyn Layer<Registry> + Send + Sync>> = vec![Box::new(buffer_layer)];
    layers.push(logging::delivered_layer(log_format, stdout_ansi, stdout));
    if let Some(writer) = log_file_writer {
        layers.push(logging::delivered_layer(log_format, false, writer));
    }
    // `from_default_env()` alone resolves to ERROR-only when RUST_LOG is
    // unset, which left a default install with effectively no operational
    // logging. INFO is the floor now; RUST_LOG still overrides it wholesale.
    let env_filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();
    let startup_directives = env_filter.to_string();
    // The filter sits behind a reload handle so an operator can widen it
    // while the process runs. It filters the output layers only, not the
    // registry as a whole, so a layer with its own filter still sees events
    // this one drops.
    let (env_filter, env_filter_handle) = tracing_subscriber::reload::Layer::new(env_filter);
    // sqlx's slow-statement warning carries the whole statement; it reaches
    // the outputs only as the short, throttled line its own layer writes.
    let not_slow_statement = tracing_subscriber::filter::filter_fn(|metadata| {
        !slow_statement_layer::is_slow_statement(metadata)
    });
    tracing_subscriber::registry()
        .with(
            layers
                .with_filter(env_filter)
                .with_filter(not_slow_statement),
        )
        .with(job_debug_layer::layer())
        .with(slow_statement_layer::layer())
        .init();
    use weaver_server_core::runtime::log_filter::{self, ApplyFault};
    log_filter::install(
        startup_directives,
        Box::new(move |directives| {
            let filter = EnvFilter::try_new(directives).map_err(|error| ApplyFault::Malformed {
                said: error.to_string(),
            })?;
            env_filter_handle
                .reload(filter)
                .map_err(|error| ApplyFault::NotReloaded {
                    said: error.to_string(),
                })
        }),
    );
    install_panic_hook();
    // After the subscriber, so the filter's own log line has somewhere to go,
    // and after the log file path is resolved, so the dump lands beside it.
    #[cfg(windows)]
    crash_dump::install_unhandled_exception_filter();

    let command = match command {
        Command::Par2 { command } => match commands::par2::run(command) {
            Ok(code) => {
                drop(log_guards.take());
                std::process::exit(code)
            }
            Err(error) => {
                error!("par2 command failed: {error}");
                drop(log_guards.take());
                std::process::exit(2);
            }
        },
        other => other,
    };

    if let Err(error) = weaver_server_core::e2e_clock::validate() {
        error!("invalid Weaver e2e clock: {error}");
        drop(log_guards.take());
        std::process::exit(1);
    }
    install_e2e_network_limits();

    let restore_locator_dir =
        weaver_server_core::persistence::setup::default_data_dir_for_config_path(&config_path);
    // Taken before anything can bind the port: whatever answers on it must be
    // able to prove itself to the desktop app.
    let desktop_secret = match &command {
        Command::Serve { .. } => match desktop_proof::ProofSecret::received() {
            Ok(secret) => secret,
            Err(error) => {
                error!("{error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        },
        _ => None,
    };
    // A schema upgrade can take long enough that a browser would give up on a
    // Weaver that is not answering, so the address answers with a holding page
    // for as long as one runs.
    let upgrade_splash = match &command {
        Command::Serve { port, base_url } => Some(http::UpgradeSplash::watch(
            config_path.clone(),
            *port,
            base_url,
            desktop_secret.clone(),
        )),
        _ => None,
    };
    // On Android a server Android is still stopping may hold the same
    // database: wait for it before anything below opens or copies it.
    #[cfg(target_os = "android")]
    if command.opens_database()
        && let Err(error) = android_host::hold_instance_lock(restore_locator_dir.clone()).await
    {
        error!("could not take the data directory's instance lock: {error}");
        drop(log_guards.take());
        std::process::exit(1);
    }
    if command.opens_database() {
        if reset_automatic_backup_settings
            && let Err(error) =
                weaver_server_core::operations::backup::reset_automatic_backup_settings(
                    &config_path,
                )
                .await
        {
            error!("failed to reset automatic-backup settings before startup: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
        let backup_result = if skip_upgrade_backup {
            tracing::error!(
                "operator skipped the pre-migration backup; this startup has no new rollback copy; remove --skip-upgrade-backup from persistent service configuration after recovery"
            );
            weaver_server_core::operations::backup::skip_upgrade_backup(&config_path).await
        } else {
            weaver_server_core::operations::backup::prepare_upgrade_backup(&config_path).await
        };
        if let Err(error) = backup_result {
            if args::upgrade_backup_required(
                require_upgrade_backup,
                std::env::var("WEAVER_REQUIRE_UPGRADE_BACKUP")
                    .ok()
                    .as_deref(),
            ) {
                error!(
                    "pre-migration backup preparation failed; refusing migration because backup protection is required: {error}"
                );
                drop(log_guards.take());
                std::process::exit(1);
            }
            error!(
                "pre-migration backup preparation failed; continuing startup without a new rollback copy and retaining the retry marker: {error}. Set --require-upgrade-backup or WEAVER_REQUIRE_UPGRADE_BACKUP=true to refuse migration on backup failure"
            );
        }
    }
    let (db, pending_download_root) =
        match bootstrap::open_database(&config_path, implicit_download_root.as_deref()) {
            Ok(db) => db,
            Err(error) => {
                error!("failed to open database: {error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        };
    // Its files and its database checks wait on a thread kept for waiting,
    // not on one the runtime runs tasks on.
    let applied = {
        let locator = restore_locator_dir.clone();
        tokio::task::spawn_blocking(move || {
            weaver_server_core::operations::apply_pending_restore(db, &locator)
        })
        .await
    };
    let (mut db, restore_outcome) = match applied {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => {
            error!("failed to apply staged restore: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
        Err(error) => {
            error!("failed to apply staged restore: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
    };
    // Every command that opens the database may have migrated it, so each one
    // records the version it ran; the next start then backs up only a real upgrade.
    if command.opens_database()
        && let Err(error) = weaver_server_core::operations::backup::record_started_version(&db)
    {
        error!("could not record the running version after database startup: {error}");
    }
    // Restoring can upgrade the restored database too, so the page stays up
    // through it. It must be down before the real server binds the port.
    if let Some(splash) = upgrade_splash {
        splash.stop().await;
    }
    let initialize_download_defaults = pending_download_root.is_some() && restore_outcome.is_none();
    // The torrent listen port the environment pins for this run, read here
    // once, before the settings first load, and handed to the database.
    // Nothing below reads the environment for it.
    match weaver_server_core::settings::service::torrent_port_pin(
        std::env::var(weaver_server_core::settings::service::TORRENT_PORT_ENV)
            .ok()
            .as_deref(),
    ) {
        Ok(pin) => db.set_torrent_port_pin(pin),
        Err(error) => {
            error!("invalid environment config: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
    }
    db.set_cross_seeding(CROSS_SEEDING);
    db.set_rss_feeds(RSS_FEEDS);
    db.set_search_sources(SEARCH_SOURCES);
    db.set_i2p_browsing(I2P_BROWSING);
    db.set_deployment(
        weaver_server_core::runtime::environment::detect_runtime_environment().deployment,
    );
    let (mut db, mut config) = if let Some(outcome) = restore_outcome {
        tracing::info!(
            restore_id = %outcome.restore_id,
            "applied staged backup restore"
        );
        let config = match db.load_config() {
            Ok(config) => config,
            Err(error) => {
                error!("failed to load restored config: {error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        };
        (db, config)
    } else {
        match bootstrap::finish_open_db_and_config(&config_path, db) {
            Ok(result) => result,
            Err(error) => {
                error!("failed to load config: {error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        }
    };
    let mut env_seed = match bootstrap::parse_env_seed_from_process() {
        Ok(seed) => seed,
        Err(error) => {
            error!("invalid environment config: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
    };

    bootstrap::seed_implicit_download_defaults(
        &mut env_seed,
        &config,
        initialize_download_defaults,
        pending_download_root.as_deref(),
        &restore_locator_dir,
    );
    bootstrap::default_data_dir_from_config_path(&config_path, &mut config);
    let data_dir = PathBuf::from(&config.data_dir);
    if let Err(error) = bootstrap::bootstrap_encryption(&data_dir, &mut db, &mut config) {
        error!("failed to bootstrap encryption key: {error}");
        drop(log_guards.take());
        std::process::exit(1);
    }
    bootstrap::reset_login_if_requested(&mut db);
    if let Err(error) = bootstrap::apply_core_env_seed(&db, &mut config, &env_seed).and_then(|_| {
        if initialize_download_defaults {
            db.delete_setting(bootstrap::PENDING_DOWNLOAD_ROOT)?;
        }
        Ok(())
    }) {
        error!("failed to seed config settings from environment: {error}");
        drop(log_guards.take());
        std::process::exit(1);
    }
    let seeded_probe_latencies =
        match bootstrap::apply_server_env_seed(&db, &mut config, &mut env_seed).await {
            Ok(latencies) => latencies,
            Err(error) => {
                error!("failed to seed servers from environment: {error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        };

    if let Err(errors) = bootstrap::validate_config(&config) {
        for message in &errors {
            error!("config: {message}");
        }
        drop(log_guards.take());
        std::process::exit(1);
    }

    let intermediate_dir = Location::from_text(&config.intermediate_dir());
    let complete_dir = Location::from_text(&config.complete_dir());
    // Only the data folder is required to serve: a saved download folder on a
    // drive that is gone must not stop Weaver from starting, or it could never
    // be pointed at another one. A one-shot download needs them up front.
    let mut required_directories = vec![("data_dir", data_dir.as_path())];
    if matches!(command, Command::Download { .. }) {
        // A folder on a share is made and written by the job itself, off
        // this thread.
        let on_this_machine = [
            ("intermediate_dir", intermediate_dir.local_path()),
            ("complete_dir", complete_dir.local_path()),
        ];
        required_directories.extend(
            on_this_machine
                .into_iter()
                .filter_map(|(label, dir)| Some((label, dir?))),
        );
    }
    if let Err(error) = bootstrap::ensure_runtime_directories(&required_directories) {
        error!("{error}");
        drop(log_guards.take());
        std::process::exit(1);
    }
    // From here a panic leaves its marker in the data folder, which the
    // next start reads before it restores any job.
    weaver_server_core::runtime::panic_trap::arm(&data_dir, env!("CARGO_PKG_VERSION"));
    let canonical_data_dir = match bootstrap::canonical(&data_dir) {
        Ok(path) => path,
        Err(error) => {
            error!("failed to canonicalize data directory: {error}");
            drop(log_guards.take());
            std::process::exit(1);
        }
    };
    if let Err(error) = db.initialize_post_processing_script_directory(
        &canonical_data_dir,
        env_seed
            .core
            .scripts_dir
            .as_deref()
            .map(std::path::Path::new),
    ) {
        error!("failed to initialize post-processing scripts directory: {error}");
        drop(log_guards.take());
        std::process::exit(1);
    }

    // Kept out of every script's reach, with the data directory.
    db.script_confinement().set_config_dir(
        bootstrap::canonical(&restore_locator_dir).unwrap_or_else(|_| restore_locator_dir.clone()),
    );

    match command {
        Command::Download {
            nzb,
            output,
            password,
            report,
            report_ack,
            force,
        } => {
            if let Err(error) = commands::download::run(
                &mut config,
                &db,
                &nzb,
                output.as_deref(),
                password.as_deref(),
                report.as_deref(),
                report_ack.as_deref(),
                force,
                &data_dir,
                &intermediate_dir,
                &complete_dir,
            )
            .await
            {
                error!("download failed: {error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        }
        Command::Serve { port, base_url } => {
            if let Err(error) = commands::serve::run(
                config,
                db,
                restore_locator_dir,
                port,
                &base_url,
                log_ring_buffer.clone(),
                seeded_probe_latencies,
                desktop_secret.clone(),
            )
            .await
            .and_then(|stop| stop.finish(desktop_secret.as_ref(), || drop(log_guards.take())))
            {
                error!("server failed: {error}");
                drop(log_guards.take());
                std::process::exit(1);
            }
        }
        Command::Par2 { .. } => unreachable!("par2 command handled before config startup"),
        Command::Nzb { .. } => unreachable!("nzb command handled before logging starts"),
        Command::Torrent { .. } => unreachable!("torrent command handled before logging starts"),
    }
}

fn load_cwd_dotenv() -> Result<bool, dotenvy::Error> {
    load_dotenv_path(Path::new(DOTENV_FILE))
}

fn load_dotenv_path(path: &Path) -> Result<bool, dotenvy::Error> {
    match dotenvy::from_path(path) {
        Ok(_) => Ok(true),
        Err(dotenvy::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

// In e2e mode only, shortens what a harness would otherwise wait out in real
// time:
// - `WEAVER_E2E_NETWORK_TIME_SCALE` divides the connection plans' timers;
// - `WEAVER_E2E_NNTP_REPLY_TIMEOUT_MS` is how long a news server's reply is
//   waited for;
// - `WEAVER_E2E_POST_SEND_LIMITS` (`<sends per Message-ID>x<new Message-IDs>`)
//   is how often an article whose sends are lost is posted.
//
// Without e2e mode, or with none of them set, nothing is installed and the
// process runs on production values. A value that cannot be read stops the
// process: a harness that asked for it would judge the wrong limits.
fn install_e2e_network_limits() {
    if !weaver_server_core::e2e_clock::e2e_mode_enabled() {
        return;
    }
    let scale = e2e_value("WEAVER_E2E_NETWORK_TIME_SCALE", |text| {
        text.parse::<std::num::NonZeroU32>().ok()
    })
    .filter(|scale| scale.get() > 1);
    let reply_timeout = e2e_value("WEAVER_E2E_NNTP_REPLY_TIMEOUT_MS", |text| {
        let ms = text.parse::<std::num::NonZeroU64>().ok()?;
        Some(std::time::Duration::from_millis(ms.get()))
    });
    if scale.is_some() || reply_timeout.is_some() {
        use weaver_nntp::plan_timing::PlanTiming;
        let mut timing = scale.map_or(PlanTiming::PRODUCTION, PlanTiming::scaled);
        if let Some(reply_timeout) = reply_timeout {
            timing.command_timeout = reply_timeout;
        }
        if weaver_nntp::plan_timing::install(timing).is_err() {
            error!("e2e network timing: plan timing was already in use before startup");
            std::process::exit(1);
        }
        tracing::info!(
            scale = scale.map_or(1, std::num::NonZeroU32::get),
            command_timeout = ?timing.command_timeout,
            delivery_verdict_interval = ?timing.delivery_verdict_interval,
            shadow_interval = ?timing.shadow_interval,
            shadow_min_pin_age = ?timing.shadow_min_pin_age,
            login_refusal_cooldown = ?timing.login_refusal_cooldown,
            route_cooldown = ?timing.route_cooldown,
            leg_cooldown_initial = ?timing.leg_cooldown_initial,
            rung_cooldown = ?timing.rung_cooldown,
            replan_interval = ?timing.replan_interval,
            pool_idle_retire = ?timing.pool_idle_retire,
            pool_idle_sweep = ?timing.pool_idle_sweep,
            "e2e network time scale installed"
        );
    }
    use weaver_server_core::posting::send_limits;
    if let Some(limits) = e2e_value(
        "WEAVER_E2E_POST_SEND_LIMITS",
        send_limits::SendLimits::parse,
    ) {
        if send_limits::install(limits).is_err() {
            error!("e2e posting send limits were already in use before startup");
            std::process::exit(1);
        }
        tracing::info!(?limits, "e2e posting send limits installed");
    }
}

// What `name` holds, as `read` reads it; none when it is unset or empty.
fn e2e_value<T>(name: &str, read: impl FnOnce(&str) -> Option<T>) -> Option<T> {
    let text = std::env::var(name).ok()?;
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let value = read(text);
    if value.is_none() {
        error!("{name}={text:?} cannot be read");
        std::process::exit(1);
    }
    value
}

fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        use weaver_server_core::runtime::panic_trap;
        let payload = panic_trap::payload_text(info.payload());
        let job = panic_trap::current_job().map(|job| job.0);

        if let Some(location) = info.location() {
            error!(
                job_id = job,
                panic.message = payload,
                panic.file = location.file(),
                panic.line = location.line(),
                panic.column = location.column(),
                "unexpected panic"
            );
        } else {
            error!(job_id = job, panic.message = payload, "unexpected panic");
        }

        // The marker the next start parks the job by. The abort that
        // follows is unchanged: this only leaves word of it behind.
        if let Some(trap) = panic_trap::armed()
            && let Err(error) = trap.record(info)
        {
            error!(%error, "the crash marker could not be written");
        }

        default_hook(info);
    }));
}

struct ResolvedLogFileConfig {
    path: PathBuf,
    explicit: bool,
}

fn resolve_log_file_config(
    cli_override: Option<&Path>,
    env_override: Option<&Path>,
    default_path: Option<PathBuf>,
) -> Option<ResolvedLogFileConfig> {
    if let Some(path) = cli_override {
        return Some(ResolvedLogFileConfig {
            path: path.to_path_buf(),
            explicit: true,
        });
    }

    if let Some(path) = env_override {
        return Some(ResolvedLogFileConfig {
            path: path.to_path_buf(),
            explicit: true,
        });
    }

    default_path.map(|path| ResolvedLogFileConfig {
        path,
        explicit: false,
    })
}

fn default_windows_log_file_path() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("LOCALAPPDATA").map(|base| {
            PathBuf::from(base)
                .join("weaver")
                .join("logs")
                .join("weaver.log")
        })
    }

    #[cfg(not(windows))]
    {
        None
    }
}

// Adapter that lets `tracing_subscriber` write to a [`LogRingBuffer`].
#[derive(Clone)]
struct LogBufferWriter(weaver_server_core::runtime::log_buffer::LogRingBuffer);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBufferWriter {
    type Writer = weaver_server_core::runtime::log_buffer::LogRingBuffer;

    fn make_writer(&'a self) -> Self::Writer {
        self.0.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::PathBuf;
    use std::sync::{LazyLock, Mutex};

    use super::*;

    static DOTENV_TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

    struct EnvVarGuard {
        key: &'static str,
        previous: Option<OsString>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let previous = std::env::var_os(key);
            unsafe { std::env::set_var(key, value) };
            Self { key, previous }
        }

        fn remove(key: &'static str) -> Self {
            let previous = std::env::var_os(key);
            unsafe { std::env::remove_var(key) };
            Self { key, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => unsafe { std::env::set_var(self.key, value) },
                None => unsafe { std::env::remove_var(self.key) },
            }
        }
    }

    struct CurrentDirGuard {
        previous: PathBuf,
    }

    impl CurrentDirGuard {
        fn enter(path: &std::path::Path) -> Self {
            let previous = std::env::current_dir().unwrap();
            std::env::set_current_dir(path).unwrap();
            Self { previous }
        }
    }

    impl Drop for CurrentDirGuard {
        fn drop(&mut self) {
            std::env::set_current_dir(&self.previous).unwrap();
        }
    }

    #[test]
    fn missing_dotenv_is_ignored() {
        let _lock = DOTENV_TEST_LOCK.lock().unwrap();
        let tempdir = tempfile::tempdir().unwrap();

        let loaded = load_dotenv_path(&tempdir.path().join(".env")).unwrap();

        assert!(!loaded);
    }

    #[test]
    fn cwd_dotenv_is_loaded() {
        let _lock = DOTENV_TEST_LOCK.lock().unwrap();
        let key = "WEAVER_DOTENV_TEST_CWD";
        let _env_guard = EnvVarGuard::remove(key);
        let tempdir = tempfile::tempdir().unwrap();
        std::fs::write(tempdir.path().join(".env"), format!("{key}=loaded\n")).unwrap();
        let _cwd_guard = CurrentDirGuard::enter(tempdir.path());

        let loaded = load_cwd_dotenv().unwrap();

        assert!(loaded);
        assert_eq!(std::env::var(key).unwrap(), "loaded");
    }

    #[test]
    fn dotenv_parse_errors_are_fatal() {
        let _lock = DOTENV_TEST_LOCK.lock().unwrap();
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path().join(".env");
        std::fs::write(&path, "BROKEN=\"unterminated\n").unwrap();

        let error = load_dotenv_path(&path).unwrap_err();

        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn process_env_wins_over_dotenv() {
        let _lock = DOTENV_TEST_LOCK.lock().unwrap();
        let key = "WEAVER_DOTENV_TEST_PRECEDENCE";
        let _env_guard = EnvVarGuard::set(key, "process");
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path().join(".env");
        std::fs::write(&path, format!("{key}=dotenv\n")).unwrap();

        let loaded = load_dotenv_path(&path).unwrap();

        assert!(loaded);
        assert_eq!(std::env::var(key).unwrap(), "process");
    }
}
