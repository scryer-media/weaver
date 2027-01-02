// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use anyhow::{Context, Result, anyhow, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use clap::{Args, Parser, Subcommand, ValueEnum};
use jiff::{Timestamp, civil::Date};
use semver::Version;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpStream};
#[cfg(unix)]
use std::os::unix::{
    fs::{OpenOptionsExt, PermissionsExt},
    process::CommandExt,
};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Output, Stdio};
#[cfg(unix)]
use std::sync::atomic::{AtomicI32, Ordering};
use std::thread;
use std::time::{Duration as StdDuration, Instant};
use toml_edit::{DocumentMut, value};

mod cross_lto;
mod i2p_list;
mod monitor;
mod par2_kit;
mod perf;
mod pgo;
mod profile_local;
mod stamp;
mod upgrade_manifest;

const BLUE: &str = "\x1b[0;34m";
const GREEN: &str = "\x1b[0;32m";
const YELLOW: &str = "\x1b[1;33m";
const BOLD: &str = "\x1b[1m";
const RESET: &str = "\x1b[0m";
const LSOF_PORT_PROBE_TIMEOUT: StdDuration = StdDuration::from_secs(3);
const TCP_PORT_PROBE_TIMEOUT: StdDuration = StdDuration::from_millis(200);
const RELEASE_DRY_RUN_CACHE_FILE: &str = "tmp/xtask-release-dry-run.json";
const RELEASE_DRY_RUN_CACHE_DIR: &str = "tmp/xtask-release-dry-run-cache";
const RELEASE_NOTES_DIR: &str = "release-notes";
#[cfg(unix)]
const BACKEND_SHUTDOWN_GRACE_PERIOD: StdDuration = StdDuration::from_secs(5);
const LOCAL_AGENT_API_KEY_NAME: &str = "xtask-local-agent";
const LOCAL_AGENT_API_KEY_SCOPE: &str = "admin";
const LOCAL_AGENT_API_KEY_FILENAME: &str = "local-agent-api-key";
const RELEASE_ALLOWED_CARGO_AUDIT_IDS: &[ReleaseAuditAllow] = &[];
const RELEASE_LOCAL_PATH_TOKENS: &[&str] = &[
    concat!("/", "Users/"),
    concat!("/", "home/"),
    concat!("C:\\", "Users\\"),
    concat!("C:/", "Users/"),
];
const RELEASE_SIBLING_E2E_TOKENS: &[&str] = &[concat!("..", "/e2e/"), concat!("..\\", "e2e\\")];
const GRAPHQL_API_COMPAT_STEP: &str = "graphql_api_compat";
// First weaver release that ships `api/graphql/schema.graphql`. Releases cut
// before this version have no committed schema to diff against, so the gate
// bootstraps its baseline instead of failing. Once a release at or after this
// version is tagged, a missing artifact is a hard release failure.
const GRAPHQL_API_BASELINE_VERSION: &str = "0.7.7";
const GRAPHQL_SCHEMA_ARTIFACT: &str = "api/graphql/schema.graphql";
const GRAPHQL_SCHEMA_EXPORT_DIR: &str = "target/xtask-release/graphql";
const WINGET_PACKAGE_IDENTIFIER: &str = "ScryerMedia.Weaver";
const WINGET_PACKAGE_NAME: &str = "Weaver";
const WINGET_MONIKER: &str = "weaver-usenet";
const WINGET_MANIFEST_VERSION: &str = "1.10.0";
const WINGET_WINDOWS_X64_ASSET: &str = "weaver-windows-x86_64.msi";
const WINGET_WINDOWS_ARM64_ASSET: &str = "weaver-windows-arm64.msi";

struct ReleaseAuditAllow {
    id: &'static str,
    expires_on: &'static str,
    reason: &'static str,
}

#[cfg(unix)]
static SIGNAL_FORWARD_PROCESS_GROUP: AtomicI32 = AtomicI32::new(0);

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask has a repo root parent")
        .to_path_buf()
}

#[derive(Parser)]
#[command(name = "cargo xtask")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Release(ReleaseArgs),
    Ci(CiArgs),
    Serve(ServeArgs),
    Deploy(DeployArgs),
    Monitor,
    Profile(ProfileArgs),
    Perf(PerfArgs),
    Pgo(PgoArgs),
    Par2(Par2Args),
    PrintRustflags(PrintRustflagsArgs),
    VerifyCryptoTarget(VerifyCryptoTargetArgs),
    /// Print shell exports that build a target with cross-language LTO; prints
    /// nothing for targets and profiles that build without it.
    CrossLtoEnv(cross_lto::CrossLtoEnvArgs),
    /// The signed I2P starter list Weaver is built with.
    I2pList(i2p_list::I2pListArgs),
}

#[derive(Args)]
struct ReleaseArgs {
    #[arg(long, conflicts_with_all = ["minor", "patch", "version"])]
    major: bool,
    #[arg(long, conflicts_with_all = ["major", "patch", "version"])]
    minor: bool,
    #[arg(long, conflicts_with_all = ["major", "minor", "version"])]
    patch: bool,
    #[arg(long)]
    dry_run: bool,
    #[arg(
        long,
        help = "Explicitly permit dangerous GraphQL changes; breaking changes still fail patch releases"
    )]
    allow_graphql_dangerous: bool,
    #[arg(
        long,
        help = "Explicitly permit breaking GraphQL changes in a patch release; this permits dangerous changes too"
    )]
    allow_graphql_breaking: bool,
    version: Option<String>,
}

#[derive(Args)]
struct CiArgs {
    #[command(subcommand)]
    command: CiCommand,
}

#[derive(Subcommand)]
enum CiCommand {
    Audit,
    Clippy,
    Winget(WingetArgs),
    /// Write a release's signed upgrade manifest for one schema generation.
    UpgradeManifest(upgrade_manifest::UpgradeManifestArgs),
}

#[derive(Args)]
struct WingetArgs {
    #[arg(long, help = "Weaver version without the weaver-v prefix")]
    version: String,
    #[arg(long, help = "Release tag that owns the Windows assets")]
    tag: Option<String>,
    #[arg(long, default_value = "scryer-media/weaver")]
    repository: String,
    #[arg(long, default_value = "release-artifacts")]
    artifacts_dir: PathBuf,
    #[arg(long, default_value = "target/winget")]
    output_dir: PathBuf,
    #[arg(long, help = "Release date in YYYY-MM-DD format; defaults to today")]
    release_date: Option<String>,
}

#[derive(Args)]
struct ServeArgs {
    #[arg(long, help = "Reset the dev SQLite database before starting Weaver")]
    clean: bool,
    #[arg(
        long,
        conflicts_with = "production_build",
        help = "Build and run the backend with the optimized E2E profile"
    )]
    release: bool,
    #[arg(
        long,
        conflicts_with = "release",
        help = "Build and run the backend with the full production release profile"
    )]
    production_build: bool,
    #[arg(
        long = "OTP",
        help = "Ask for the one-time setup code on first-time setup, as a container does; \
                a loopback dev backend otherwise sets up without one"
    )]
    otp: bool,
    target: Option<String>,
}

impl ServeArgs {
    fn cargo_profile(&self) -> Option<&'static str> {
        if self.production_build {
            Some("release")
        } else if self.release {
            Some("e2e")
        } else {
            None
        }
    }
}

#[derive(Args)]
struct PrintRustflagsArgs {
    #[arg(long)]
    target: Option<String>,
    #[arg(long)]
    lane: Option<ReleaseLane>,
    #[arg(long)]
    ci: bool,
}

#[derive(Args)]
struct VerifyCryptoTargetArgs {
    #[arg(long)]
    target: String,
    #[arg(long)]
    lane: ReleaseLane,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum ReleaseLane {
    Portable,
    #[value(name = "cortex-a76")]
    CortexA76,
    #[value(name = "apple-m1")]
    AppleM1,
}

impl ReleaseLane {
    fn as_suffix(self) -> &'static str {
        match self {
            Self::Portable => "portable",
            Self::CortexA76 => "cortex-a76",
            Self::AppleM1 => "apple-m1",
        }
    }
}

#[cfg(unix)]
struct SignalForwarder {
    previous_sigint: libc::sigaction,
    previous_sigterm: libc::sigaction,
    previous_sighup: libc::sigaction,
}

#[cfg(unix)]
impl Drop for SignalForwarder {
    fn drop(&mut self) {
        SIGNAL_FORWARD_PROCESS_GROUP.store(0, Ordering::Relaxed);
        unsafe {
            let _ = libc::sigaction(libc::SIGINT, &self.previous_sigint, std::ptr::null_mut());
            let _ = libc::sigaction(libc::SIGTERM, &self.previous_sigterm, std::ptr::null_mut());
            let _ = libc::sigaction(libc::SIGHUP, &self.previous_sighup, std::ptr::null_mut());
        }
    }
}

#[cfg(not(unix))]
struct SignalForwarder;

impl SignalForwarder {
    // Put the previous signal handlers back. Where none were installed
    // there is nothing to restore.
    fn uninstall(self) {}
}

#[derive(Args)]
struct DeployArgs {
    #[command(subcommand)]
    command: DeployCommand,
}

#[derive(Subcommand)]
enum DeployCommand {
    Local(DeployLocalArgs),
}

#[derive(Args)]
struct DeployLocalArgs {
    target: Option<String>,
    /// Port to run the local Weaver server on (default: 9090).
    #[arg(long, short = 'p', default_value_t = 9090)]
    port: u16,
    /// Skip the frontend and Rust release builds; reuse the existing
    /// `target/release/weaver` binary as-is. Fails if that binary is missing.
    #[arg(long)]
    no_build: bool,
}

#[derive(Args)]
struct ProfileArgs {
    #[command(subcommand)]
    command: ProfileCommand,
}

#[derive(Subcommand)]
enum ProfileCommand {
    Local(ProfileLocalArgs),
}

#[derive(Args)]
struct ProfileLocalArgs {
    duration_seconds: Option<String>,
    interval_millis: Option<String>,
}

#[derive(Args)]
struct PerfArgs {
    #[command(subcommand)]
    command: PerfCommand,
}

#[derive(Args)]
struct PgoArgs {
    #[command(subcommand)]
    command: PgoCommand,
}

#[derive(Subcommand)]
enum PgoCommand {
    Collect(PgoCollectArgs),
}

#[derive(Args)]
struct PgoCollectArgs {
    /// Absolute or repo-relative path to the sibling e2e checkout.
    #[arg(long)]
    e2e_dir: Option<PathBuf>,
    /// Absolute or repo-relative output directory for the instrumented build,
    /// raw profiles, merged profdata, and e2e artifacts.
    #[arg(long)]
    out_dir: Option<PathBuf>,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<String>,
}

#[derive(Subcommand)]
enum PerfCommand {
    /// Compare matched PAR2 verification and repair workloads.
    Par2Compare(perf::compare::Options),
    #[command(name = "par2-x86", disable_help_flag = true)]
    Par2X86(ForwardArgs),
    #[command(name = "real-download", disable_help_flag = true)]
    RealDownload(ForwardArgs),
}

#[derive(Args)]
struct Par2Args {
    #[command(subcommand)]
    command: Par2Command,
}

#[derive(Subcommand)]
enum Par2Command {
    #[command(name = "finalize-kit", disable_help_flag = true)]
    FinalizeKit(ForwardArgs),
}

#[derive(Args)]
struct ForwardArgs {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<String>,
}

#[derive(Copy, Clone, Eq, PartialEq, ValueEnum)]
enum VersionBump {
    Patch,
    Minor,
    Major,
}

#[derive(Clone)]
struct TaskContext {
    repo_root: PathBuf,
}

impl TaskContext {
    fn new() -> Self {
        Self {
            repo_root: repo_root(),
        }
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.repo_root.join(relative)
    }

    fn command(&self, program: impl AsRef<OsStr>) -> Command {
        Command::new(program)
    }

    fn command_in(&self, program: impl AsRef<OsStr>, cwd: &Path) -> Command {
        let mut command = Command::new(program);
        command.current_dir(cwd);
        command
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ReleaseDryRunCache {
    success: bool,
    created_at: String,
    git_commit: String,
    #[serde(default)]
    validated_tree: Option<String>,
    branch: String,
    worktree_clean_at_start: bool,
    release_args: String,
    latest_tag_seen: Option<String>,
    next_version: String,
    tag_name: String,
    validated_steps: Vec<String>,
    #[serde(default)]
    release_notes_path: Option<String>,
    #[serde(default)]
    release_notes_sha256: Option<String>,
    failure_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReleaseDryRunExpectations<'a> {
    validated_tree: &'a str,
    release_args: &'a str,
    latest_tag_seen: Option<&'a str>,
    next_version: &'a str,
    tag_name: &'a str,
    release_notes_path: &'a str,
    release_notes_sha256: &'a str,
}

#[derive(Default)]
struct PortProbeState {
    lsof_timed_out: bool,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let ctx = TaskContext::new();

    match cli.command {
        Commands::Release(args) => run_release(&ctx, args),
        Commands::Ci(args) => match args.command {
            CiCommand::Audit => run_cargo_audit_validation(&ctx, "ci-audit"),
            CiCommand::Clippy => run_clippy_ci(&ctx),
            CiCommand::Winget(args) => run_ci_winget(&ctx, args),
            CiCommand::UpgradeManifest(args) => upgrade_manifest::run_upgrade_manifest(args),
        },
        Commands::Serve(args) => run_serve(&ctx, args),
        Commands::Deploy(args) => match args.command {
            DeployCommand::Local(args) => run_deploy_local(&ctx, args),
        },
        Commands::Monitor => monitor::run(&ctx),
        Commands::Profile(args) => match args.command {
            ProfileCommand::Local(args) => profile_local::run(&ctx, args),
        },
        Commands::Perf(args) => match args.command {
            PerfCommand::Par2Compare(args) => perf::compare::run(args),
            PerfCommand::Par2X86(args) => perf::run_par2_x86(&ctx, args.args),
            PerfCommand::RealDownload(args) => perf::run_real_download(&ctx, args.args),
        },
        Commands::Pgo(args) => match args.command {
            PgoCommand::Collect(args) => pgo::run_collect(&ctx, args),
        },
        Commands::Par2(args) => match args.command {
            Par2Command::FinalizeKit(args) => par2_kit::run(&ctx, args.args),
        },
        Commands::PrintRustflags(args) => run_print_rustflags(args),
        Commands::VerifyCryptoTarget(args) => run_verify_crypto_target(args),
        Commands::CrossLtoEnv(args) => cross_lto::run(args),
        Commands::I2pList(args) => i2p_list::run(&ctx, &args),
    }
}

fn run_print_rustflags(args: PrintRustflagsArgs) -> Result<()> {
    let flags = if args.ci {
        let target = args
            .target
            .as_deref()
            .context("--target is required with --ci")?;
        let lane = args.lane.context("--lane is required with --ci")?;
        ci_rustflags_for_target(target, lane)?
    } else {
        if args.lane.is_some() {
            bail!("--lane is only supported with --ci");
        }
        host_local_rustflags()
    };
    println!("{flags}");
    Ok(())
}

fn run_verify_crypto_target(args: VerifyCryptoTargetArgs) -> Result<()> {
    verify_crypto_target(&args.target, args.lane)?;
    println!(
        "native crypto config ok for {} ({})",
        args.target,
        args.lane.as_suffix()
    );
    Ok(())
}

fn host_local_rustflags() -> String {
    local_rustflags_for_host(std::env::consts::ARCH, std::env::consts::OS)
}

fn local_rustflags_for_host(host_arch: &str, host_os: &str) -> String {
    let mut flags = vec!["-C target-cpu=native".to_string()];
    if host_arch == "aarch64" {
        flags.push("--cfg aes_armv8".to_string());
        if host_os != "windows" {
            flags.push("--cfg chacha20_force_neon".to_string());
        }
    }
    flags.join(" ")
}

/// The targets Weaver ships for with its native crypto.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NativeTarget {
    X86Mac,
    ArmMac,
    X86Linux,
    ArmLinux,
    X86Windows,
    ArmWindows,
}

impl NativeTarget {
    /// The target a triple names, or none for one Weaver does not ship.
    pub(crate) fn parse(triple: &str) -> Option<Self> {
        Some(match triple {
            "x86_64-apple-darwin" => Self::X86Mac,
            "aarch64-apple-darwin" => Self::ArmMac,
            "x86_64-unknown-linux-musl" => Self::X86Linux,
            "aarch64-unknown-linux-musl" => Self::ArmLinux,
            "x86_64-pc-windows-msvc" => Self::X86Windows,
            "aarch64-pc-windows-msvc" => Self::ArmWindows,
            _ => return None,
        })
    }

    fn supports(self, lane: ReleaseLane) -> bool {
        match lane {
            ReleaseLane::Portable => true,
            ReleaseLane::CortexA76 => self == Self::ArmLinux,
            ReleaseLane::AppleM1 => self == Self::ArmMac,
        }
    }
}

fn ci_rustflags_for_target(triple: &str, lane: ReleaseLane) -> Result<String> {
    let Some(target) = NativeTarget::parse(triple).filter(|target| target.supports(lane)) else {
        bail!(
            "unsupported lane {} for rustflags target {triple}",
            lane.as_suffix()
        );
    };

    let mut flags = Vec::new();
    match target {
        NativeTarget::X86Windows => {
            flags.push("-C target-feature=+crt-static");
            flags.push("-C linker=rust-lld");
        }
        // No flags: rustc's default CPU.
        NativeTarget::X86Mac | NativeTarget::X86Linux => {}
        NativeTarget::ArmMac => {
            if lane == ReleaseLane::AppleM1 {
                flags.push("-C target-cpu=apple-m1");
            }
            flags.push("--cfg aes_armv8");
            flags.push("--cfg chacha20_force_neon");
        }
        NativeTarget::ArmWindows => {
            flags.push("--cfg aes_armv8");
            flags.push("-C target-feature=+crt-static");
            flags.push("-C linker=rust-lld");
        }
        NativeTarget::ArmLinux => {
            if lane == ReleaseLane::CortexA76 {
                flags.push("-C target-cpu=cortex-a76");
            }
            flags.push("--cfg aes_armv8");
            flags.push("--cfg chacha20_force_neon");
        }
    }

    Ok(flags.join(" "))
}

fn verify_crypto_target(target: &str, lane: ReleaseLane) -> Result<()> {
    let Some(native) = NativeTarget::parse(target) else {
        bail!("unsupported native crypto target: {target}");
    };
    if !native.supports(lane) {
        bail!(
            "unsupported lane {} for native crypto target {target}",
            lane.as_suffix()
        );
    }

    let flags = ci_rustflags_for_target(target, lane)?;
    let has = |needle: &str| flags.split_whitespace().any(|token| token == needle);
    let has_prefix = |prefix: &str| {
        flags
            .split_whitespace()
            .any(|token| token.starts_with(prefix))
    };

    match native {
        NativeTarget::X86Mac | NativeTarget::X86Linux => {
            if has_prefix("target-cpu=") {
                bail!("unexpected x86_64 optimized target-cpu for {target}: {flags}");
            }
            if has("aes_armv8") || has("chacha20_force_neon") || has("linker=rust-lld") {
                bail!("unexpected ARM or Windows flags for {target}: {flags}");
            }
        }
        NativeTarget::X86Windows => {
            if !has("linker=rust-lld") {
                bail!("missing Windows x86_64 linker flag for {target}: {flags}");
            }
            if !has("target-feature=+crt-static") {
                bail!("missing Windows x86_64 static CRT flag for {target}: {flags}");
            }
            if has_prefix("target-cpu=") {
                bail!("unexpected Windows x86_64 optimized target-cpu for {target}: {flags}");
            }
            if has("aes_armv8") || has("chacha20_force_neon") {
                bail!("unexpected ARM flags for {target}: {flags}");
            }
        }
        NativeTarget::ArmMac => {
            if !has("aes_armv8") || !has("chacha20_force_neon") {
                bail!("missing Apple ARM crypto flags for {target}: {flags}");
            }
            if lane == ReleaseLane::AppleM1 && !has("target-cpu=apple-m1") {
                bail!("missing Apple ARM crypto flags for {target}: {flags}");
            }
            if lane == ReleaseLane::Portable && has("target-cpu=apple-m1") {
                bail!("unexpected Apple ARM optimized target-cpu for {target}: {flags}");
            }
            if has("linker=rust-lld") {
                bail!("unexpected Windows linker flag for {target}: {flags}");
            }
        }
        NativeTarget::ArmLinux => {
            if !has("aes_armv8") || !has("chacha20_force_neon") {
                bail!("missing Linux ARM crypto flags for {target}: {flags}");
            }
            if lane == ReleaseLane::CortexA76 && !has("target-cpu=cortex-a76") {
                bail!("missing Linux ARM optimized target-cpu for {target}: {flags}");
            }
            if lane == ReleaseLane::Portable && has("target-cpu=cortex-a76") {
                bail!("unexpected Linux ARM optimized target-cpu for {target}: {flags}");
            }
            if has("linker=rust-lld") {
                bail!("unexpected Windows linker flag for {target}: {flags}");
            }
        }
        NativeTarget::ArmWindows => {
            if !has("aes_armv8") || !has("linker=rust-lld") {
                bail!("missing Windows ARM crypto/linker flags for {target}: {flags}");
            }
            if !has("target-feature=+crt-static") {
                bail!("missing Windows ARM static CRT flag for {target}: {flags}");
            }
            if has_prefix("target-cpu=") {
                bail!("unexpected Windows ARM optimized target-cpu for {target}: {flags}");
            }
            if has("chacha20_force_neon") {
                bail!("unexpected non-Windows ARM neon flag for {target}: {flags}");
            }
        }
    }

    Ok(())
}

fn step(message: impl AsRef<str>) {
    println!("\n{BLUE}{BOLD}▶  {}{RESET}", message.as_ref());
}

fn ok(message: impl AsRef<str>) {
    println!("   {GREEN}✓  {}{RESET}", message.as_ref());
}

fn warn(message: impl AsRef<str>) {
    eprintln!("   {YELLOW}⚠  {}{RESET}", message.as_ref());
}

fn prefixed_step(prefix: &str, message: impl AsRef<str>) {
    println!("{prefix}{BLUE}{BOLD}▶  {}{RESET}", message.as_ref());
}

fn prefixed_ok(prefix: &str, message: impl AsRef<str>) {
    println!("{prefix}{GREEN}✓  {}{RESET}", message.as_ref());
}

fn command_available(command: &str) -> Result<bool> {
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("command -v {command} >/dev/null 2>&1"))
        .status()?;
    Ok(status.success())
}

fn require_command(command: &str) -> Result<()> {
    if command_available(command)? {
        Ok(())
    } else {
        bail!("{command} is required")
    }
}

fn run_status(command: &mut Command) -> Result<ExitStatus> {
    Ok(command.status()?)
}

fn run_checked(command: &mut Command) -> Result<()> {
    let debug = format!("{command:?}");
    let status = run_status(command)?;
    if !status.success() {
        bail!("command failed: {debug}");
    }
    Ok(())
}

fn run_capture(command: &mut Command) -> Result<String> {
    let debug = format!("{command:?}");
    let output = command.output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("command failed: {debug}\n{stderr}");
    }
    Ok(String::from_utf8_lossy_owned(output.stdout))
}

fn run_output_with_timeout(command: &mut Command, timeout: StdDuration) -> Result<Option<Output>> {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let deadline = Instant::now() + timeout;

    loop {
        if child.try_wait()?.is_some() {
            return Ok(Some(child.wait_with_output()?));
        }
        if Instant::now() >= deadline {
            terminate_child(&mut child);
            return Ok(None);
        }
        thread::sleep(StdDuration::from_millis(25));
    }
}

fn terminate_child(child: &mut Child) {
    let _ = child.kill();
    let deadline = Instant::now() + StdDuration::from_millis(500);
    while Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        thread::sleep(StdDuration::from_millis(25));
    }
}

fn read_pid_command_line(pid: &str) -> Result<Option<String>> {
    let output = Command::new("ps")
        .args(["-o", "command=", "-p", pid])
        .output()?;
    if !output.status.success() {
        return Ok(None);
    }
    let command = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if command.is_empty() {
        Ok(None)
    } else {
        Ok(Some(command))
    }
}

fn command_matches_local_weaver(command_line: &str, binaries: &[PathBuf]) -> bool {
    binaries.iter().any(|binary| {
        let binary = binary.display().to_string();
        command_line == binary || command_line.starts_with(&format!("{binary} "))
    })
}

fn list_port_pids(ctx: &TaskContext, port: u16, probe: &mut PortProbeState) -> Result<Vec<String>> {
    if probe.lsof_timed_out {
        if port_accepts_tcp(port) {
            bail!(
                "Port {port} is reachable, but a previous lsof check timed out. \
                 Refusing to continue without a safe owner check."
            );
        }
        return Ok(Vec::new());
    }

    let mut lsof = ctx.command("lsof");
    lsof.args([&format!("-tiTCP:{port}"), "-sTCP:LISTEN"]);
    let Some(output) = run_output_with_timeout(&mut lsof, LSOF_PORT_PROBE_TIMEOUT)? else {
        probe.lsof_timed_out = true;
        if port_accepts_tcp(port) {
            bail!(
                "Timed out while identifying the process listening on port {port}. \
                 The port is reachable, so refusing to continue without a safe owner check."
            );
        }
        println!(
            "    lsof timed out while checking port {port}; no localhost listener detected, continuing."
        );
        return Ok(Vec::new());
    };
    if !output.status.success() {
        return Ok(Vec::new());
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

#[expect(clippy::disallowed_methods, reason = "tooling probes a local port")]
fn port_accepts_tcp(port: u16) -> bool {
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&address, TCP_PORT_PROBE_TIMEOUT).is_ok()
}

fn signal_pids(ctx: &TaskContext, pids: &[String], signal: Option<&str>) -> Result<()> {
    if pids.is_empty() {
        return Ok(());
    }
    let mut kill = ctx.command("kill");
    if let Some(signal) = signal {
        kill.arg(signal);
    }
    kill.args(pids);
    let _ = run_status(&mut kill);
    Ok(())
}

fn run_streaming(command: &mut Command, prefix: &'static str) -> Result<()> {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let stdout_thread = stdout.map(|stdout| pipe_stdout(stdout, prefix));
    let stderr_thread = stderr.map(|stderr| pipe_stderr(stderr, prefix));
    let status = child.wait()?;
    if let Some(thread) = stdout_thread {
        let _ = thread.join();
    }
    if let Some(thread) = stderr_thread {
        let _ = thread.join();
    }
    if !status.success() {
        bail!("command failed: {command:?}");
    }
    Ok(())
}

fn pipe_stdout(stream: ChildStdout, prefix: &'static str) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let reader = BufReader::new(stream);
        for line in reader.lines().map_while(Result::ok) {
            println!("{prefix}{line}");
        }
    })
}

fn pipe_stderr(stream: ChildStderr, prefix: &'static str) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let reader = BufReader::new(stream);
        for line in reader.lines().map_while(Result::ok) {
            eprintln!("{prefix}{line}");
        }
    })
}

fn git_capture(ctx: &TaskContext, args: &[&str]) -> Result<String> {
    let mut command = ctx.command_in("git", &ctx.repo_root);
    command.args(args);
    run_capture(&mut command)
}

fn latest_weaver_tag(ctx: &TaskContext) -> Result<Option<String>> {
    let tags = git_capture(ctx, &["tag", "--sort=-version:refname"])?;
    let weaver_tag = tags
        .lines()
        .find(|line| line.starts_with("weaver-v"))
        .map(ToOwned::to_owned);
    if weaver_tag.is_some() {
        return Ok(weaver_tag);
    }
    Ok(tags
        .lines()
        .find(|line| {
            let trimmed = line.trim();
            trimmed
                .split('.')
                .all(|segment| !segment.is_empty() && segment.chars().all(|ch| ch.is_ascii_digit()))
                && trimmed.matches('.').count() == 2
        })
        .map(ToOwned::to_owned))
}

fn git_status_porcelain(ctx: &TaskContext) -> Result<String> {
    git_capture(ctx, &["status", "--porcelain"])
}

fn porcelain_status_paths(status: &str) -> Vec<String> {
    status
        .lines()
        .filter(|line| line.len() > 3)
        .map(|line| {
            let entry = line[3..].trim();
            entry
                .rsplit_once(" -> ")
                .map_or(entry, |(_, renamed)| renamed)
                .trim_matches('"')
                .to_string()
        })
        .collect()
}

// True when the only uncommitted path is this release's notes file.
//
// Release notes are a required input written before the dry run, so a tree that
// carries nothing else is treated as ready instead of prompting the operator.
fn dirty_paths_are_release_notes_only(status: &str, release_notes_relative: &str) -> bool {
    let paths = porcelain_status_paths(status);
    !paths.is_empty() && paths.iter().all(|path| path == release_notes_relative)
}

fn git_tracked_dirty_paths(ctx: &TaskContext) -> Result<Vec<PathBuf>> {
    let mut command = ctx.command_in("git", &ctx.repo_root);
    command.args(["diff", "--name-only", "HEAD", "--"]);
    let output = run_capture(&mut command)?;
    Ok(output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| ctx.path(line))
        .collect())
}

fn git_tracked_files(ctx: &TaskContext) -> Result<Vec<PathBuf>> {
    let mut command = ctx.command_in("git", &ctx.repo_root);
    command.args(["ls-files", "-z"]);
    let debug = format!("{command:?}");
    let output = command.output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("command failed: {debug}\n{stderr}");
    }

    Ok(output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .map(|entry| ctx.path(String::from_utf8_lossy(entry).as_ref()))
        .collect())
}

fn scan_release_hygiene_content(path: &Path, content: &str) -> Vec<String> {
    let mut violations = Vec::new();

    for (line_number, line) in content.lines().enumerate() {
        let line_number = line_number + 1;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        if RELEASE_LOCAL_PATH_TOKENS
            .iter()
            .any(|token| line.contains(token))
        {
            violations.push(format!(
                "{}:{line_number}: local absolute path reference: {trimmed}",
                path.display()
            ));
        }

        if RELEASE_SIBLING_E2E_TOKENS
            .iter()
            .any(|token| line.contains(token))
        {
            violations.push(format!(
                "{}:{line_number}: sibling e2e repo reference: {trimmed}",
                path.display()
            ));
        }
    }

    violations
}

fn release_hygiene_violations(ctx: &TaskContext) -> Result<Vec<String>> {
    let mut violations = Vec::new();

    for path in git_tracked_files(ctx)? {
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        if bytes.contains(&0) {
            continue;
        }

        let relative = path.trim_prefix(&ctx.repo_root).to_path_buf();
        let content = String::from_utf8_lossy(&bytes);
        violations.extend(scan_release_hygiene_content(&relative, &content));
    }

    violations.sort();
    Ok(violations)
}

fn current_branch(ctx: &TaskContext) -> Result<String> {
    git_capture(ctx, &["rev-parse", "--abbrev-ref", "HEAD"]).map(|value| value.trim().to_string())
}

fn current_head_commit(ctx: &TaskContext) -> Result<String> {
    git_capture(ctx, &["rev-parse", "HEAD"]).map(|value| value.trim().to_string())
}

fn prompt_continue_if_dirty(ctx: &TaskContext) -> Result<()> {
    let status = git_status_porcelain(ctx)?;
    if status.trim().is_empty() {
        return Ok(());
    }
    warn("Working tree has uncommitted changes:");
    for line in status.lines() {
        eprintln!("     {line}");
    }
    eprint!("\n   Continue anyway? [y/N] ");
    io::stderr().flush()?;
    let mut response = String::new();
    io::stdin().read_line(&mut response)?;
    if !matches!(response.trim(), "y" | "Y") {
        bail!("aborted");
    }
    Ok(())
}

fn changed_file(ctx: &TaskContext, path: &Path) -> Result<bool> {
    let output = git_capture(ctx, &["status", "--short", "--", &path.to_string_lossy()])?;
    Ok(!output.trim().is_empty())
}

fn current_tracked_tree(ctx: &TaskContext) -> Result<String> {
    if git_status_porcelain(ctx)?.trim().is_empty() {
        return git_capture(ctx, &["rev-parse", "HEAD^{tree}"])
            .map(|value| value.trim().to_string());
    }

    let snapshot = git_stash_create_snapshot(ctx)?
        .ok_or_else(|| anyhow!("failed to snapshot tracked worktree state"))?;
    git_capture(ctx, &["rev-parse", &format!("{snapshot}^{{tree}}")])
        .map(|value| value.trim().to_string())
}

fn new_tracked_dirty_paths(
    ctx: &TaskContext,
    tracked_dirty_paths_before: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    let tracked_dirty_before = tracked_dirty_paths_before
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    let tracked_dirty_after = git_tracked_dirty_paths(ctx)?
        .into_iter()
        .collect::<BTreeSet<_>>();
    Ok(tracked_dirty_after
        .difference(&tracked_dirty_before)
        .cloned()
        .collect())
}

fn commit_release_generated_changes(
    ctx: &TaskContext,
    paths: &[PathBuf],
    message: &str,
) -> Result<bool> {
    if paths.is_empty() {
        return Ok(false);
    }

    let mut add = ctx.command_in("git", &ctx.repo_root);
    add.arg("add");
    add.args(paths);
    run_checked(&mut add)?;

    let mut commit = ctx.command_in("git", &ctx.repo_root);
    commit.args(["commit", "-m", message]);
    run_checked(&mut commit)?;
    Ok(true)
}

fn git_checkout_paths(ctx: &TaskContext, paths: &[PathBuf]) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let mut command = ctx.command_in("git", &ctx.repo_root);
    command.arg("checkout").arg("--");
    command.args(paths);
    run_checked(&mut command)
}

fn git_checkout_paths_from_source(
    ctx: &TaskContext,
    source: Option<&str>,
    paths: &[PathBuf],
) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let mut command = ctx.command_in("git", &ctx.repo_root);
    command.arg("checkout");
    if let Some(source) = source {
        command.arg(source);
    }
    command.arg("--");
    command.args(paths);
    run_checked(&mut command)
}

fn git_stash_create_snapshot(ctx: &TaskContext) -> Result<Option<String>> {
    let snapshot = git_capture(ctx, &["stash", "create", "xtask release dry run snapshot"])?;
    let snapshot = snapshot.trim();
    if snapshot.is_empty() {
        Ok(None)
    } else {
        Ok(Some(snapshot.to_string()))
    }
}

fn release_notes_path(ctx: &TaskContext, tag_name: &str) -> PathBuf {
    ctx.path(RELEASE_NOTES_DIR).join(format!("{tag_name}.md"))
}

fn release_notes_path_relative(tag_name: &str) -> String {
    format!("{RELEASE_NOTES_DIR}/{tag_name}.md")
}

// Where the authoring context is written, relative to the repo and spelled
// with `/` on every platform, the way the instructions print it.
fn release_notes_context_path_relative(tag_name: &str) -> String {
    format!("tmp/xtask-release-notes/{tag_name}-context.md")
}

fn release_notes_context_path(ctx: &TaskContext, tag_name: &str) -> PathBuf {
    let mut path = ctx.repo_root.clone();
    path.extend(release_notes_context_path_relative(tag_name).split('/'));
    path
}

fn release_notes_sha256(path: &Path) -> Result<String> {
    let bytes = fs::read(path).with_context(|| {
        format!(
            "failed to read release notes for checksum at {}",
            path.display()
        )
    })?;
    Ok(sha256_hex(&bytes))
}

fn release_notes_headings(tag_name: &str, next_version: &Version) -> (String, String) {
    (
        format!("# Weaver {next_version} release notes"),
        format!("# {tag_name}"),
    )
}

fn release_notes_context(
    ctx: &TaskContext,
    latest_tag: Option<&str>,
    tag_name: &str,
    next_version: &Version,
) -> String {
    let range = latest_tag
        .map(|tag| format!("{tag}..HEAD"))
        .unwrap_or_else(|| "HEAD".to_string());
    let commit_log = git_capture(
        ctx,
        &[
            "log",
            "--no-merges",
            "--no-show-signature",
            "--date=short",
            "--pretty=format:%h %ad %s",
            &range,
        ],
    )
    .unwrap_or_default();
    let changed_files = if let Some(tag) = latest_tag {
        git_capture(ctx, &["diff", "--name-status", &format!("{tag}..HEAD")]).unwrap_or_default()
    } else {
        git_capture(ctx, &["ls-files"]).unwrap_or_default()
    };
    let diffstat = if latest_tag.is_some() {
        git_capture(ctx, &["diff", "--stat", &range]).unwrap_or_default()
    } else {
        String::new()
    };
    let (preferred_heading, tag_heading) = release_notes_headings(tag_name, next_version);

    format!(
        r#"# Release Notes Authoring Context

Proposed tag: {tag_name}
Proposed version: {next_version}
Previous tag: {previous_tag}
Commit range: {range}
Write the notes to: {notes_path}

## Required output contract

- Write Markdown only.
- The first line must be exactly `{preferred_heading}` or `{tag_heading}`.
- Summarize user-facing changes first, under `## Highlights`.
- Describe what changed for someone running Weaver, not which files or commits changed.
- Keep wording suitable for a GitHub Release.
- Do not mention local filesystem paths.
- Do not include AI, agent, or release-process markers.
- Do not include placeholder text.
- Do not use the word `placeholder`; describe missing data directly.

## Commit log

```text
{commit_log}
```

## Changed files

```text
{changed_files}
```

## Diffstat

```text
{diffstat}
```
"#,
        previous_tag = latest_tag.unwrap_or("none"),
        notes_path = release_notes_path_relative(tag_name),
    )
}

fn write_release_notes_context(
    ctx: &TaskContext,
    latest_tag: Option<&str>,
    tag_name: &str,
    next_version: &Version,
) -> Result<PathBuf> {
    let context_path = release_notes_context_path(ctx, tag_name);
    if let Some(parent) = context_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let context = release_notes_context(ctx, latest_tag, tag_name, next_version);
    fs::write(&context_path, context)
        .with_context(|| format!("failed to write {}", context_path.display()))?;
    Ok(context_path)
}

fn validate_release_notes_document(
    path: &Path,
    tag_name: &str,
    next_version: &Version,
) -> Result<()> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read release notes at {}", path.display()))?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        bail!("release notes are empty");
    }
    let (preferred_heading, tag_heading) = release_notes_headings(tag_name, next_version);
    let heading = trimmed.lines().next();
    if heading != Some(preferred_heading.as_str()) && heading != Some(tag_heading.as_str()) {
        bail!("release notes must start with `{preferred_heading}` or `{tag_heading}`");
    }
    let lower = trimmed.to_ascii_lowercase();
    for placeholder in ["todo:", "tbd", "placeholder", "<insert", "lorem ipsum"] {
        if lower.contains(placeholder) {
            bail!("release notes contain placeholder text: {placeholder}");
        }
    }
    let violations = scan_release_hygiene_content(path, &content);
    if !violations.is_empty() {
        bail!(
            "release notes contain release hygiene violations:\n{}",
            violations.join("\n")
        );
    }
    Ok(())
}

fn release_notes_authoring_instructions(
    latest_tag: Option<&str>,
    tag_name: &str,
    next_version: &Version,
    context_path: Option<&str>,
    dry_run: bool,
) -> String {
    let (preferred_heading, tag_heading) = release_notes_headings(tag_name, next_version);
    let notes_path = release_notes_path_relative(tag_name);
    let context_step = context_path.map_or_else(
        || {
            let range = latest_tag.map_or_else(|| "HEAD".to_string(), |tag| format!("{tag}..HEAD"));
            format!(
                "  1. Read `git log --no-merges {range}` to learn what changed in this release."
            )
        },
        |path| {
            format!("  1. Read {path} for this release's commit log, changed files, and diffstat.")
        },
    );
    let retry = if dry_run {
        "  5. Re-run the same `cargo xtask release --dry-run` command."
    } else {
        "  5. Re-run `cargo xtask release --dry-run` with the same release selection, then retry \
         this release."
    };

    format!(
        "The release workflow does not write release notes. Author them, then run the release \
         again.\n\n\
         If you are an agent running this command, do this now instead of stopping:\n\
         {context_step}\n\
         \x20 2. Read the two or three most recent files in {RELEASE_NOTES_DIR}/ for tone, \
         structure, and level of detail.\n\
         \x20 3. Write {notes_path} yourself, in your own words.\n\
         \x20 4. Requirements:\n\
         \x20    - First line exactly `{preferred_heading}` (or `{tag_heading}`).\n\
         \x20    - Lead with user-facing changes under `## Highlights`.\n\
         \x20    - Say what changed for someone running Weaver, not which files or commits \
         changed.\n\
         \x20    - No placeholder text (`TODO:`, `TBD`, `placeholder`, `<insert`).\n\
         \x20    - No AI, agent, or release-process markers.\n\
         \x20    - No local filesystem paths.\n\
         {retry}"
    )
}

// Refuses a release, dry or real, whose notes are missing or unusable.
//
// The failure writes an authoring context (commit log, changed files, diffstat)
// under `tmp/` and says how to write the notes, so the next run can proceed.
fn require_release_notes(
    ctx: &TaskContext,
    latest_tag: Option<&str>,
    tag_name: &str,
    next_version: &Version,
    dry_run: bool,
) -> Result<PathBuf> {
    let notes_path = release_notes_path(ctx, tag_name);
    let notes_relative = release_notes_path_relative(tag_name);
    let problem = if notes_path.is_file() {
        validate_release_notes_document(&notes_path, tag_name, next_version)
            .err()
            .map(|error| format!("release notes at {notes_relative} are not usable: {error:#}"))
    } else {
        Some(format!(
            "release notes are missing: {notes_relative} does not exist"
        ))
    };

    let Some(problem) = problem else {
        return Ok(notes_path);
    };

    let context_relative = write_release_notes_context(ctx, latest_tag, tag_name, next_version)
        .ok()
        .map(|_| release_notes_context_path_relative(tag_name));
    let instructions = release_notes_authoring_instructions(
        latest_tag,
        tag_name,
        next_version,
        context_relative.as_deref(),
        dry_run,
    );
    bail!("{problem}\n\n{instructions}")
}

// Commits this release's notes on their own when they are uncommitted.
//
// Only the notes path is committed, whatever else is staged, so the dry run and
// the real release both validate and cache a tree that already carries them.
fn commit_release_notes_if_changed(
    ctx: &TaskContext,
    notes_path: &Path,
    next_version: &Version,
) -> Result<bool> {
    if !changed_file(ctx, notes_path)? {
        return Ok(false);
    }
    let mut add = ctx.command_in("git", &ctx.repo_root);
    add.arg("add").arg("--").arg(notes_path);
    run_checked(&mut add)?;
    let mut commit = ctx.command_in("git", &ctx.repo_root);
    commit
        .args([
            "commit",
            "-m",
            &format!("docs: add Weaver {next_version} release notes"),
            "--",
        ])
        .arg(notes_path);
    run_checked(&mut commit)?;
    Ok(true)
}

// The GraphQL compatibility findings a release was told to let through.
// Permitting breaking changes permits dangerous ones too.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct GraphqlOverrides {
    dangerous: bool,
    breaking: bool,
}

impl GraphqlOverrides {
    fn from_args(args: &ReleaseArgs) -> Self {
        Self {
            dangerous: args.allow_graphql_dangerous,
            breaking: args.allow_graphql_breaking,
        }
    }
}

fn release_args_signature(
    explicit: Option<&Version>,
    bump: VersionBump,
    graphql: GraphqlOverrides,
) -> String {
    let mut signature = explicit.map_or_else(
        || format!("bump:{}", version_bump_label(bump)),
        |version| format!("version:{version}"),
    );
    if graphql.dangerous {
        signature.push_str(":allow-graphql-dangerous");
    }
    if graphql.breaking {
        signature.push_str(":allow-graphql-breaking");
    }
    signature
}

fn version_bump_label(bump: VersionBump) -> &'static str {
    match bump {
        VersionBump::Patch => "patch",
        VersionBump::Minor => "minor",
        VersionBump::Major => "major",
    }
}

fn parse_bump(args: &ReleaseArgs) -> Result<(VersionBump, Option<Version>)> {
    let explicit = match &args.version {
        Some(version) => Some(Version::parse(version.trim_start_matches('v'))?),
        None => None,
    };
    let bump = if args.major {
        VersionBump::Major
    } else if args.minor {
        VersionBump::Minor
    } else {
        VersionBump::Patch
    };
    Ok((bump, explicit))
}

fn release_dry_run_cache_path(ctx: &TaskContext) -> PathBuf {
    ctx.path(RELEASE_DRY_RUN_CACHE_FILE)
}

fn release_dry_run_cache_dir(ctx: &TaskContext) -> PathBuf {
    ctx.path(RELEASE_DRY_RUN_CACHE_DIR)
}

fn clear_release_dry_run_cache(ctx: &TaskContext) -> Result<()> {
    let cache_path = release_dry_run_cache_path(ctx);
    if cache_path.exists() {
        fs::remove_file(&cache_path)
            .with_context(|| format!("failed to remove {}", cache_path.display()))?;
    }

    let cache_dir = release_dry_run_cache_dir(ctx);
    if cache_dir.exists() {
        fs::remove_dir_all(&cache_dir)
            .with_context(|| format!("failed to remove {}", cache_dir.display()))?;
    }

    Ok(())
}

fn write_release_dry_run_cache(ctx: &TaskContext, cache: &ReleaseDryRunCache) -> Result<()> {
    let path = release_dry_run_cache_path(ctx);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    fs::write(&path, serde_json::to_string_pretty(cache)? + "\n")
        .with_context(|| format!("failed to write {}", path.display()))
}

fn load_release_dry_run_cache(ctx: &TaskContext) -> Result<ReleaseDryRunCache> {
    let path = release_dry_run_cache_path(ctx);
    let raw =
        fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?;
    serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
}

fn release_dry_run_cache_rejection_reason(
    cache: &ReleaseDryRunCache,
    expected: &ReleaseDryRunExpectations<'_>,
) -> Option<String> {
    if !cache.success {
        return Some("previous dry run did not complete successfully".to_string());
    }
    if !cache.worktree_clean_at_start {
        return Some("dry run started from a dirty worktree".to_string());
    }
    if cache.validated_tree.as_deref() != Some(expected.validated_tree) {
        return Some("prepared tracked tree changed since dry run".to_string());
    }
    if cache.release_args != expected.release_args {
        return Some("release arguments changed since dry run".to_string());
    }
    if cache.latest_tag_seen.as_deref() != expected.latest_tag_seen {
        return Some("latest release tag changed since dry run".to_string());
    }
    if cache.next_version != expected.next_version {
        return Some("computed next version changed since dry run".to_string());
    }
    if cache.tag_name != expected.tag_name {
        return Some("computed release tag changed since dry run".to_string());
    }
    if cache.release_notes_path.as_deref() != Some(expected.release_notes_path) {
        return Some("release notes path changed since dry run".to_string());
    }
    if cache.release_notes_sha256.as_deref() != Some(expected.release_notes_sha256) {
        return Some("release notes changed since dry run".to_string());
    }
    None
}

fn restore_dry_run_tracked_changes(
    ctx: &TaskContext,
    tracked_dirty_paths_before_validation: &[PathBuf],
    dirty_snapshot: Option<&str>,
) -> Result<()> {
    let tracked_dirty_paths_after_validation = git_tracked_dirty_paths(ctx)?;
    if tracked_dirty_paths_after_validation.is_empty() {
        return Ok(());
    }

    let tracked_dirty_before = tracked_dirty_paths_before_validation
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    let tracked_dirty_after = tracked_dirty_paths_after_validation
        .into_iter()
        .collect::<BTreeSet<_>>();

    let restore_from_head = tracked_dirty_after
        .difference(&tracked_dirty_before)
        .cloned()
        .collect::<Vec<_>>();
    let restore_from_snapshot = tracked_dirty_after
        .intersection(&tracked_dirty_before)
        .cloned()
        .collect::<Vec<_>>();

    git_checkout_paths(ctx, &restore_from_head)?;
    if !restore_from_snapshot.is_empty() {
        let snapshot = dirty_snapshot.ok_or_else(|| {
            anyhow!("missing dry-run snapshot for preexisting tracked worktree changes")
        })?;
        git_checkout_paths_from_source(ctx, Some(snapshot), &restore_from_snapshot)?;
    }

    Ok(())
}

fn next_version(current: &Version, bump: VersionBump) -> Version {
    let mut next = current.clone();
    match bump {
        VersionBump::Patch => next.patch += 1,
        VersionBump::Minor => {
            next.minor += 1;
            next.patch = 0;
        }
        VersionBump::Major => {
            next.major += 1;
            next.minor = 0;
            next.patch = 0;
        }
    }
    next.pre = Default::default();
    next.build = Default::default();
    next
}

fn write_workspace_version(path: &Path, version: &Version) -> Result<()> {
    let mut document = fs::read_to_string(path)?
        .parse::<DocumentMut>()
        .with_context(|| format!("failed to parse {}", path.display()))?;
    document["workspace"]["package"]["version"] = value(version.to_string());
    fs::write(path, document.to_string())?;
    Ok(())
}

const CHART_IMAGE_PREFIX: &str = "      image: ghcr.io/scryer-media/weaver:";

// The Helm chart ships the Weaver release of its own version: its version,
// its appVersion and the image it names follow the workspace. Every other
// line is kept as it is. A chart without exactly one of each is refused, so
// none is left behind.
fn write_chart_version(path: &Path, version: &Version) -> Result<()> {
    let chart = fs::read_to_string(path)?;
    let mut rewritten = chart;
    for (prefix, line) in [
        ("version: ", format!("version: {version}")),
        ("appVersion: ", format!("appVersion: \"{version}\"")),
        (CHART_IMAGE_PREFIX, format!("{CHART_IMAGE_PREFIX}{version}")),
    ] {
        let found = rewritten
            .lines()
            .filter(|current| current.starts_with(prefix))
            .count();
        if found != 1 {
            bail!(
                "{} must have exactly one line starting with `{}`, found {found}",
                path.display(),
                prefix.trim()
            );
        }
        rewritten = rewritten
            .lines()
            .map(|current| {
                let kept = if current.starts_with(prefix) {
                    line.as_str()
                } else {
                    current
                };
                format!("{kept}\n")
            })
            .collect();
    }
    fs::write(path, rewritten)?;
    Ok(())
}

const WINDOWS_CLIPPY_TARGET: &str = "x86_64-pc-windows-msvc";
const CI_CLIPPY_ARGS: &[&str] = &[
    "--workspace",
    "--locked",
    "--lib",
    "--bins",
    "--tests",
    "--examples",
    "--benches",
];

fn run_clippy_ci(ctx: &TaskContext) -> Result<()> {
    println!("Running cargo clippy for host target");
    let mut command = ctx.command_in("cargo", &ctx.repo_root);
    command.arg("clippy").args(CI_CLIPPY_ARGS);
    command.args(["--", "-D", "warnings"]);
    run_checked(&mut command)?;

    install_lint_tools(ctx, HOST_NAME_LOOKUP_LINT)?;
    println!("Running the host name lookup lint");
    let mut command = ctx.command_in("cargo", &ctx.repo_root);
    command.args([
        "dylint",
        "--path",
        HOST_NAME_LOOKUP_LINT,
        "--workspace",
        "--",
    ]);
    command.args(CI_CLIPPY_ARGS.iter().filter(|arg| **arg != "--workspace"));
    run_checked(&mut command)?;

    install_lint_tools(ctx, DIRECT_JSON_LINT)?;
    println!("Running the direct JSON lint");
    let mut command = ctx.command_in("cargo", &ctx.repo_root);
    command.args(["dylint", "--path", DIRECT_JSON_LINT, "--workspace", "--"]);
    // Tests read and write with serde_json as they like.
    command.args(["--locked", "--lib", "--bins"]);
    run_checked(&mut command)?;

    if !command_available("cargo-xwin")? {
        warn("cargo-xwin not installed — installing");
        let mut install = ctx.command_in("cargo", &ctx.repo_root);
        install.args(["install", "--locked", "cargo-xwin"]);
        run_checked(&mut install)?;
    }
    println!("Running cargo clippy for {WINDOWS_CLIPPY_TARGET}");
    let mut command = ctx.command_in("cargo", &ctx.repo_root);
    command.args(["xwin", "clippy", "--target", WINDOWS_CLIPPY_TARGET]);
    command.args(CI_CLIPPY_ARGS);
    command.args(["--", "-D", "warnings"]);
    if std::env::var_os(WINDOWS_SPECTRE_LIB_DIR_VAR).is_none()
        && let Some(dir) = xwin_crt_lib_dir()
    {
        command.env(WINDOWS_SPECTRE_LIB_DIR_VAR, dir);
    }
    run_checked(&mut command)
}

// A dependency's Windows build refuses to go on without the MSVC Spectre
// libraries, which the xwin SDK does not carry. Clippy checks and never links,
// so it is given the SDK's own libraries; a set variable is left as it is.
const WINDOWS_SPECTRE_LIB_DIR_VAR: &str = "MSVC_SPECTRE_LIB_DIR_x86_64_pc_windows_msvc";

// Where cargo-xwin keeps the SDK's C runtime libraries for the clippy target.
fn xwin_crt_lib_dir() -> Option<PathBuf> {
    let cache = match std::env::var_os("XWIN_CACHE_DIR") {
        Some(dir) => PathBuf::from(dir),
        None => {
            let home = PathBuf::from(std::env::var_os("HOME")?);
            if cfg!(target_os = "macos") {
                home.join("Library/Caches/cargo-xwin")
            } else {
                std::env::var_os("XDG_CACHE_HOME")
                    .map_or_else(|| home.join(".cache"), PathBuf::from)
                    .join("cargo-xwin")
            }
        }
    };
    Some(cache.join("xwin/crt/lib/x86_64"))
}

const HOST_NAME_LOOKUP_LINT: &str = "lints/host_name_lookup";
const DIRECT_JSON_LINT: &str = "lints/direct_json";
const DYLINT_VERSION: &str = "6.4.0";

// The nightly a lint's own rust-toolchain.toml names, and the dylint tools
// at the version CI pins, each installed only when missing. The tools are
// built with that nightly: they need a newer compiler than Weaver's own.
fn install_lint_tools(ctx: &TaskContext, lint: &str) -> Result<()> {
    let path = ctx.repo_root.join(lint).join("rust-toolchain.toml");
    let toolchain = fs::read_to_string(&path)?
        .parse::<DocumentMut>()
        .with_context(|| format!("failed to parse {}", path.display()))?;
    let channel = toolchain["toolchain"]["channel"]
        .as_str()
        .with_context(|| format!("{} names no channel", path.display()))?;
    let components: Vec<&str> = toolchain["toolchain"]["components"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|component| component.as_str())
        .collect();
    let installed = run_capture(Command::new("rustup").args(["toolchain", "list"]))?;
    if !installed
        .lines()
        .any(|line| line.starts_with(&format!("{channel}-")))
    {
        warn(format!("{channel} not installed — installing"));
        let mut install = Command::new("rustup");
        install.args(["toolchain", "install", channel, "--profile", "minimal"]);
        if !components.is_empty() {
            install.args(["--component", &components.join(",")]);
        }
        run_checked(&mut install)?;
    }
    for tool in ["cargo-dylint", "dylint-link"] {
        if !command_available(tool)? {
            warn(format!("{tool} not installed — installing"));
            let mut install = ctx.command_in("cargo", &ctx.repo_root);
            install.arg(format!("+{channel}"));
            install.args(["install", "--locked", tool, "--version", DYLINT_VERSION]);
            run_checked(&mut install)?;
        }
    }
    Ok(())
}

fn run_ci_winget(ctx: &TaskContext, args: WingetArgs) -> Result<()> {
    step("Preparing WinGet portable manifests");
    let version = normalize_winget_version(&args.version)?;
    let tag_name = args
        .tag
        .unwrap_or_else(|| format!("weaver-v{version}"))
        .trim()
        .to_string();
    let expected_tag = format!("weaver-v{version}");
    if tag_name != expected_tag {
        bail!("WinGet tag/version mismatch: expected {expected_tag}, got {tag_name}");
    }
    let repository = normalize_github_repository(&args.repository)?;
    let release_date = args
        .release_date
        .unwrap_or_else(|| stamp::utc_now().date().to_string());
    validate_winget_release_date(&release_date)?;

    let artifacts_dir = if args.artifacts_dir.is_absolute() {
        args.artifacts_dir
    } else {
        ctx.repo_root.join(args.artifacts_dir)
    };
    let output_dir = if args.output_dir.is_absolute() {
        args.output_dir
    } else {
        ctx.repo_root.join(args.output_dir)
    };
    let artifacts = collect_winget_artifacts(&repository, &tag_name, &artifacts_dir)?;
    let manifest_dir = write_winget_manifests(&output_dir, &version, &release_date, &artifacts)?;

    ok(format!(
        "Generated WinGet manifests in {}",
        manifest_dir.display()
    ));
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WingetArtifact {
    architecture: &'static str,
    installer_url: String,
    installer_sha256: String,
    product_code: String,
}

#[derive(Debug, Deserialize)]
struct WingetMsiMetadata {
    product_code: String,
}

fn normalize_winget_version(raw: &str) -> Result<Version> {
    let trimmed = raw.trim();
    let version = trimmed
        .strip_prefix("weaver-v")
        .or_else(|| trimmed.strip_prefix('v'))
        .unwrap_or(trimmed);
    Version::parse(version).with_context(|| format!("invalid Weaver version: {raw}"))
}

fn normalize_github_repository(raw: &str) -> Result<String> {
    let repository = raw.trim().trim_matches('/').to_string();
    let mut parts = repository.split('/');
    let owner = parts.next().filter(|part| !part.is_empty());
    let name = parts.next().filter(|part| !part.is_empty());
    if owner.is_none() || name.is_none() || parts.next().is_some() || repository.contains("://") {
        bail!("GitHub repository must be owner/name, got {raw}");
    }
    Ok(repository)
}

fn validate_winget_release_date(release_date: &str) -> Result<()> {
    Date::strptime("%Y-%m-%d", release_date)
        .with_context(|| format!("release date must be YYYY-MM-DD, got {release_date}"))?;
    Ok(())
}

fn collect_winget_artifacts(
    repository: &str,
    tag_name: &str,
    artifacts_dir: &Path,
) -> Result<Vec<WingetArtifact>> {
    [
        ("x64", WINGET_WINDOWS_X64_ASSET),
        ("arm64", WINGET_WINDOWS_ARM64_ASSET),
    ]
    .into_iter()
    .map(|(architecture, asset_name)| {
        let path = artifacts_dir.join(asset_name);
        let bytes =
            fs::read(&path).with_context(|| format!("failed to read {}", path.display()))?;
        let metadata_path = artifacts_dir.join(format!("{asset_name}.json"));
        let metadata: WingetMsiMetadata = serde_json::from_slice(
            &fs::read(&metadata_path)
                .with_context(|| format!("failed to read {}", metadata_path.display()))?,
        )
        .with_context(|| format!("failed to parse {}", metadata_path.display()))?;
        if !is_windows_product_code(&metadata.product_code) {
            bail!(
                "{} contains an invalid MSI ProductCode: {}",
                metadata_path.display(),
                metadata.product_code
            );
        }
        let installer_sha256 = sha256_hex(&bytes).to_ascii_uppercase();
        let installer_url =
            format!("https://github.com/{repository}/releases/download/{tag_name}/{asset_name}");
        Ok(WingetArtifact {
            architecture,
            installer_url,
            installer_sha256,
            product_code: metadata.product_code,
        })
    })
    .collect()
}

fn is_windows_product_code(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 38
        && bytes[0] == b'{'
        && bytes[37] == b'}'
        && [9, 14, 19, 24]
            .into_iter()
            .all(|index| bytes[index] == b'-')
        && bytes
            .iter()
            .enumerate()
            .filter(|(index, _)| !matches!(index, 0 | 9 | 14 | 19 | 24 | 37))
            .all(|(_, byte)| byte.is_ascii_hexdigit())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join("")
}

fn write_winget_manifests(
    output_dir: &Path,
    version: &Version,
    release_date: &str,
    artifacts: &[WingetArtifact],
) -> Result<PathBuf> {
    let manifest_dir = output_dir
        .join(WINGET_PACKAGE_IDENTIFIER)
        .join(version.to_string());
    if manifest_dir.exists() {
        fs::remove_dir_all(&manifest_dir)
            .with_context(|| format!("failed to clear {}", manifest_dir.display()))?;
    }
    fs::create_dir_all(&manifest_dir)
        .with_context(|| format!("failed to create {}", manifest_dir.display()))?;

    write_text_file(
        &manifest_dir.join(format!("{WINGET_PACKAGE_IDENTIFIER}.yaml")),
        &winget_version_manifest(version),
    )?;
    write_text_file(
        &manifest_dir.join(format!("{WINGET_PACKAGE_IDENTIFIER}.locale.en-US.yaml")),
        &winget_locale_manifest(version),
    )?;
    write_text_file(
        &manifest_dir.join(format!("{WINGET_PACKAGE_IDENTIFIER}.installer.yaml")),
        &winget_installer_manifest(version, release_date, artifacts),
    )?;
    Ok(manifest_dir)
}

fn write_text_file(path: &Path, content: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    fs::write(path, content).with_context(|| format!("failed to write {}", path.display()))
}

fn winget_version_manifest(version: &Version) -> String {
    format!(
        "# yaml-language-server: $schema=https://aka.ms/winget-manifest.version.{WINGET_MANIFEST_VERSION}.schema.json\n\n\
PackageIdentifier: {WINGET_PACKAGE_IDENTIFIER}\n\
PackageVersion: {version}\n\
DefaultLocale: en-US\n\
ManifestType: version\n\
ManifestVersion: {WINGET_MANIFEST_VERSION}\n"
    )
}

fn winget_locale_manifest(version: &Version) -> String {
    format!(
        "# yaml-language-server: $schema=https://aka.ms/winget-manifest.defaultLocale.{WINGET_MANIFEST_VERSION}.schema.json\n\n\
PackageIdentifier: {WINGET_PACKAGE_IDENTIFIER}\n\
PackageVersion: {version}\n\
PackageLocale: en-US\n\
Publisher: Scryer Media\n\
PublisherUrl: https://www.scryer.media/\n\
PublisherSupportUrl: https://github.com/scryer-media/weaver/issues\n\
Author: Scryer Media\n\
PackageName: {WINGET_PACKAGE_NAME}\n\
PackageUrl: https://github.com/scryer-media/weaver\n\
License: GPL-3.0-or-later with UnRAR restriction\n\
LicenseUrl: https://github.com/scryer-media/weaver/blob/main/LICENSE\n\
Copyright: Copyright (c) Scryer Media\n\
ShortDescription: High-performance Usenet binary downloader.\n\
Description: Weaver is a Usenet binary downloader that handles downloading, decoding, PAR2 verification and repair, and archive extraction.\n\
Moniker: {WINGET_MONIKER}\n\
Tags:\n\
- downloader\n\
- media\n\
- nntp\n\
- par2\n\
- usenet\n\
ReleaseNotesUrl: https://github.com/scryer-media/weaver/releases/tag/weaver-v{version}\n\
ManifestType: defaultLocale\n\
ManifestVersion: {WINGET_MANIFEST_VERSION}\n"
    )
}

fn winget_installer_manifest(
    version: &Version,
    release_date: &str,
    artifacts: &[WingetArtifact],
) -> String {
    let installers = artifacts
        .iter()
        .map(|artifact| {
            format!(
                // The braces must be single-quoted: unquoted, YAML parses
                // {GUID} as a flow mapping and winget rejects the manifest.
                "- Architecture: {}\n  InstallerUrl: {}\n  InstallerSha256: {}\n  ProductCode: '{}'",
                artifact.architecture,
                artifact.installer_url,
                artifact.installer_sha256,
                artifact.product_code,
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "# yaml-language-server: $schema=https://aka.ms/winget-manifest.installer.{WINGET_MANIFEST_VERSION}.schema.json\n\n\
PackageIdentifier: {WINGET_PACKAGE_IDENTIFIER}\n\
PackageVersion: {version}\n\
InstallerType: msi\n\
InstallModes:\n\
- silent\n\
UpgradeBehavior: install\n\
ReleaseDate: {release_date}\n\
Installers:\n\
{installers}\n\
ManifestType: installer\n\
ManifestVersion: {WINGET_MANIFEST_VERSION}\n"
    )
}

fn run_release(ctx: &TaskContext, args: ReleaseArgs) -> Result<()> {
    step("Determining next version");
    let latest_tag = latest_weaver_tag(ctx)?;
    let current_version = latest_tag
        .as_deref()
        .map(|tag| Version::parse(tag.trim_start_matches("weaver-v")))
        .transpose()?
        .unwrap_or_else(|| Version::new(0, 0, 0));
    let (bump, explicit) = parse_bump(&args)?;
    let graphql_overrides = GraphqlOverrides::from_args(&args);
    let release_args = release_args_signature(explicit.as_ref(), bump, graphql_overrides);
    let next_version = explicit.unwrap_or_else(|| next_version(&current_version, bump));
    let tag_name = format!("weaver-v{next_version}");

    println!(
        "   Latest tag : {}",
        latest_tag.as_deref().unwrap_or("none")
    );
    println!("   Next tag   : {tag_name}");
    if args.allow_graphql_dangerous {
        warn("Dangerous GraphQL changes explicitly permitted by --allow-graphql-dangerous");
    }
    if args.allow_graphql_breaking {
        warn(
            "Breaking and dangerous GraphQL changes explicitly permitted by --allow-graphql-breaking",
        );
    }
    if args.dry_run {
        println!(
            "   {YELLOW}(dry run — no tags or pushes; only uncommitted release notes are committed){RESET}"
        );
    }

    step("Pre-flight checks");
    let tags = git_capture(ctx, &["tag"])?;
    if tags.lines().any(|line| line == tag_name) {
        bail!("Tag {tag_name} already exists");
    }
    let branch = current_branch(ctx)?;
    println!("   Branch : {branch}");
    let release_notes_file = require_release_notes(
        ctx,
        latest_tag.as_deref(),
        &tag_name,
        &next_version,
        args.dry_run,
    )?;
    let release_notes_relative = release_notes_path_relative(&tag_name);
    println!("   Notes  : {release_notes_relative}");
    let status_at_start = git_status_porcelain(ctx)?;
    if !status_at_start.trim().is_empty() {
        if dirty_paths_are_release_notes_only(&status_at_start, &release_notes_relative) {
            println!("   {YELLOW}Release notes are uncommitted; committing them first{RESET}");
        } else {
            prompt_continue_if_dirty(ctx)?;
        }
    }
    if commit_release_notes_if_changed(ctx, &release_notes_file, &next_version)? {
        ok(format!("Committed {release_notes_relative}"));
    }
    let git_commit = current_head_commit(ctx)?;
    let worktree_clean_at_start = git_status_porcelain(ctx)?.trim().is_empty();
    let release_notes_sha256 = release_notes_sha256(&release_notes_file)?;
    require_command("gh")?;
    ok("Pre-flight OK");

    let cache_path = release_dry_run_cache_path(ctx);
    let mut reused_dry_run_cache = false;
    if args.dry_run {
        clear_release_dry_run_cache(ctx)?;
        write_release_dry_run_cache(
            ctx,
            &ReleaseDryRunCache {
                success: false,
                created_at: stamp::for_record(&stamp::utc_now()),
                git_commit: git_commit.clone(),
                validated_tree: None,
                branch: branch.clone(),
                worktree_clean_at_start,
                release_args: release_args.clone(),
                latest_tag_seen: latest_tag.clone(),
                next_version: next_version.to_string(),
                tag_name: tag_name.clone(),
                validated_steps: Vec::new(),
                release_notes_path: None,
                release_notes_sha256: None,
                failure_message: Some("dry run did not complete".to_string()),
            },
        )?;
    }

    let tracked_dirty_paths_before_validation = if args.dry_run || !reused_dry_run_cache {
        git_tracked_dirty_paths(ctx)?
    } else {
        Vec::new()
    };
    let dirty_snapshot = if args.dry_run && !tracked_dirty_paths_before_validation.is_empty() {
        git_stash_create_snapshot(ctx)?
    } else {
        None
    };

    if !reused_dry_run_cache {
        step("Running release prep validation");
        let prep_result = run_weaver_release_prep(
            ctx,
            "[prep] ",
            latest_tag.as_deref(),
            &next_version,
            graphql_overrides,
        );
        if let Err(error) = &prep_result {
            warn(format!("Release prep validation failed: {error:#}"));
        }

        let validation_result = (|| {
            prep_result?;
            ok("Release prep validation passed");

            let prepared_tree = current_tracked_tree(ctx)?;
            // The refreshed GraphQL schema artifact is committed with the
            // version bump, not with the prep changes.
            let schema_artifact = ctx.path(GRAPHQL_SCHEMA_ARTIFACT);
            let (starter_list_paths, prep_generated_paths): (Vec<_>, Vec<_>) =
                new_tracked_dirty_paths(ctx, &tracked_dirty_paths_before_validation)?
                    .into_iter()
                    .filter(|path| *path != schema_artifact)
                    .partition(|path| i2p_list::is_pin(ctx, path));

            if !args.dry_run {
                step("Committing prep-generated changes");
                let message = "build: update the built-in I2P starter list";
                if commit_release_generated_changes(ctx, &starter_list_paths, message)? {
                    ok("Committed the new I2P starter list");
                }
                if commit_release_generated_changes(ctx, &prep_generated_paths, "chore: fmt")? {
                    ok("Committed prep-generated changes");
                } else {
                    ok("No prep-generated changes to commit");
                }
            }

            if !args.dry_run && worktree_clean_at_start && cache_path.is_file() {
                match load_release_dry_run_cache(ctx) {
                    Ok(cache) => {
                        let next_version_text = next_version.to_string();
                        let expected = ReleaseDryRunExpectations {
                            validated_tree: &prepared_tree,
                            release_args: &release_args,
                            latest_tag_seen: latest_tag.as_deref(),
                            next_version: &next_version_text,
                            tag_name: &tag_name,
                            release_notes_path: &release_notes_relative,
                            release_notes_sha256: &release_notes_sha256,
                        };
                        if let Some(reason) =
                            release_dry_run_cache_rejection_reason(&cache, &expected)
                        {
                            println!("   {YELLOW}Skipping dry-run cache reuse: {reason}{RESET}");
                        } else {
                            ok("Reused dry-run cache; skipping clippy and nextest");
                            reused_dry_run_cache = true;
                        }
                    }
                    Err(error) => {
                        println!("   {YELLOW}Skipping dry-run cache reuse: {error:#}{RESET}");
                    }
                }
            }

            if !reused_dry_run_cache {
                step("Running Rust validation");
                let rust_result = run_weaver_rust_heavy_validation(ctx, "[rust] ");
                if let Err(error) = &rust_result {
                    warn(format!("Rust validation failed: {error:#}"));
                }
                rust_result?;
                ok("Rust validation passed");
            }

            Ok::<(Vec<String>, String), anyhow::Error>((
                vec![
                    "release_prep_validation".to_string(),
                    "rust_validation".to_string(),
                    GRAPHQL_API_COMPAT_STEP.to_string(),
                ],
                prepared_tree,
            ))
        })();

        if args.dry_run {
            let restore_result = restore_dry_run_tracked_changes(
                ctx,
                &tracked_dirty_paths_before_validation,
                dirty_snapshot.as_deref(),
            );

            match validation_result {
                Ok((validated_steps, prepared_tree)) => {
                    restore_result?;
                    write_release_dry_run_cache(
                        ctx,
                        &ReleaseDryRunCache {
                            success: true,
                            created_at: stamp::for_record(&stamp::utc_now()),
                            git_commit: git_commit.clone(),
                            validated_tree: Some(prepared_tree),
                            branch: branch.clone(),
                            worktree_clean_at_start,
                            release_args: release_args.clone(),
                            latest_tag_seen: latest_tag.clone(),
                            next_version: next_version.to_string(),
                            tag_name: tag_name.clone(),
                            validated_steps,
                            release_notes_path: Some(release_notes_relative.clone()),
                            release_notes_sha256: Some(release_notes_sha256.clone()),
                            failure_message: None,
                        },
                    )?;
                    println!(
                        "\n{YELLOW}{BOLD}Dry run complete — stopping before commit/tag/push.{RESET}"
                    );
                    println!("  Version {next_version} validated OK.");
                    println!("  Dry-run cache: {}", cache_path.display());
                    return Ok(());
                }
                Err(error) => {
                    restore_result?;
                    return Err(error);
                }
            }
        }

        validation_result?;
    }

    let cargo_toml = ctx.path("Cargo.toml");
    step(format!("Updating workspace version to {next_version}"));
    write_workspace_version(&cargo_toml, &next_version)?;
    ok(format!("Workspace version updated to {next_version}"));

    let chart_yaml = ctx.path("charts/weaver/Chart.yaml");
    write_chart_version(&chart_yaml, &next_version)?;
    ok(format!("Chart version updated to {next_version}"));

    sync_release_workspace_lockfile(ctx)?;

    if reused_dry_run_cache {
        ok("Skipped post-bump cargo check via dry-run cache reuse");
    } else {
        step("Running cargo check after version bump");
        let mut cargo_check = ctx.command_in("cargo", &ctx.repo_root);
        cargo_check.arg("check");
        run_checked(&mut cargo_check)?;
        ok("cargo check passed");
    }

    step("Committing version bump");
    let mut changed = Vec::new();
    if changed_file(ctx, &cargo_toml)? {
        changed.push(cargo_toml.clone());
    }
    if changed_file(ctx, &chart_yaml)? {
        changed.push(chart_yaml.clone());
    }
    let cargo_lock = ctx.path("Cargo.lock");
    let npm_lock = ctx.path("apps/weaver-web/package-lock.json");
    if cargo_lock.exists() && changed_file(ctx, &cargo_lock)? {
        changed.push(cargo_lock.clone());
    }
    if npm_lock.exists() && changed_file(ctx, &npm_lock)? {
        changed.push(npm_lock.clone());
    }
    maybe_add_changed_graphql_schema_artifact(ctx, &mut changed)?;
    if !changed.is_empty() {
        let mut add = ctx.command_in("git", &ctx.repo_root);
        add.arg("add");
        add.args(&changed);
        run_checked(&mut add)?;
        let mut commit = ctx.command_in("git", &ctx.repo_root);
        commit.args([
            "commit",
            "-m",
            &format!("release: bump weaver to {next_version}"),
        ]);
        run_checked(&mut commit)?;
        ok("Committed version bump");
    } else {
        ok("Nothing to commit");
    }

    step(format!("Creating signed tag {tag_name}"));
    let mut tag = ctx.command_in("git", &ctx.repo_root);
    tag.args(["tag", "-s", &tag_name, "-m", &format!("Release {tag_name}")]);
    run_checked(&mut tag)?;
    ok(format!("Tag {tag_name} created"));

    step("Pushing to origin");
    let mut push_branch = ctx.command_in("git", &ctx.repo_root);
    push_branch.args(["push", "origin", &branch]);
    run_checked(&mut push_branch)?;
    let mut push_tag = ctx.command_in("git", &ctx.repo_root);
    push_tag.args(["push", "origin", &tag_name]);
    run_checked(&mut push_tag)?;
    ok(format!("Pushed {branch} and tag {tag_name}"));

    println!("\n{GREEN}{BOLD}Released {tag_name}{RESET}");
    Ok(())
}

fn sync_release_workspace_lockfile(ctx: &TaskContext) -> Result<()> {
    step("Syncing Cargo.lock after version bump");
    let mut update = ctx.command_in("cargo", &ctx.repo_root);
    update.args(["update", "--workspace"]);
    run_checked(&mut update)?;
    ok("Cargo.lock synced for release version bump");
    Ok(())
}

// The cheap checks, cheapest first, in the order Scryer's release runs them,
// so a broken release fails in minutes instead of after the Rust validation.
fn run_weaver_release_prep(
    ctx: &TaskContext,
    prefix: &'static str,
    latest_tag: Option<&str>,
    next_version: &Version,
    graphql: GraphqlOverrides,
) -> Result<()> {
    run_weaver_release_container_contract_validation(ctx, prefix)?;
    i2p_list::refresh(ctx)?;
    run_weaver_web_audit(ctx, prefix)?;
    run_weaver_rust_audit(ctx, prefix)?;
    run_weaver_rust_fmt(ctx, prefix)?;
    run_weaver_web_lint(ctx, prefix)?;
    run_weaver_graphql_api_compat_validation(ctx, prefix, latest_tag, next_version, graphql)?;
    run_weaver_release_hygiene_validation(ctx, prefix)?;
    run_weaver_web_build(ctx, prefix)
}

fn run_weaver_release_container_contract_validation(
    ctx: &TaskContext,
    prefix: &'static str,
) -> Result<()> {
    prefixed_step(prefix, "Checking release publish configuration");
    let mut command = ctx.command_in("sh", &ctx.repo_root);
    command.args(["docker/validate-release-build-config.sh", "--config-only"]);
    run_checked(&mut command)?;
    prefixed_ok(prefix, "Release publish configuration passed");
    Ok(())
}

fn run_weaver_release_hygiene_validation(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    prefixed_step(prefix, "Checking release hygiene");
    let violations = release_hygiene_violations(ctx)?;
    if !violations.is_empty() {
        bail!(
            "release hygiene check failed:\n{}",
            violations
                .into_iter()
                .map(|violation| format!("  - {violation}"))
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
    prefixed_ok(prefix, "Release hygiene check passed");
    Ok(())
}

// Export the current GraphQL SDL, diff it against the schema shipped by the
// previous release, and refresh the committed `api/graphql/schema.graphql`
// artifact. In a patch release dangerous changes require an explicit
// override, and breaking changes require the breaking override, which covers
// dangerous ones too. A minor or major version increase permits both.
fn run_weaver_graphql_api_compat_validation(
    ctx: &TaskContext,
    prefix: &'static str,
    latest_tag: Option<&str>,
    next_version: &Version,
    graphql: GraphqlOverrides,
) -> Result<()> {
    prefixed_step(prefix, "Exporting current GraphQL schema");
    let export_dir = ctx.path(GRAPHQL_SCHEMA_EXPORT_DIR);
    fs::create_dir_all(&export_dir)
        .with_context(|| format!("failed to create {}", export_dir.display()))?;
    let current_schema_path = export_dir.join("schema.graphql");
    let previous_schema_path = export_dir.join("previous-schema.graphql");
    let mut export = ctx.command_in("cargo", &ctx.repo_root);
    export.args([
        "run",
        "--locked",
        "--quiet",
        "-p",
        "weaver-server-api",
        "--bin",
        "export-graphql-schema",
    ]);
    let current_sdl = run_capture(&mut export).context("failed to export GraphQL schema")?;
    fs::write(&current_schema_path, current_sdl).with_context(|| {
        format!(
            "failed to write current GraphQL schema to {}",
            current_schema_path.display()
        )
    })?;
    prefixed_ok(prefix, "Current GraphQL schema exported");

    match read_previous_release_graphql_schema(ctx, latest_tag) {
        Ok(previous_sdl) => {
            fs::write(&previous_schema_path, previous_sdl).with_context(|| {
                format!(
                    "failed to write previous GraphQL schema to {}",
                    previous_schema_path.display()
                )
            })?;
            prefixed_step(prefix, "Checking GraphQL API compatibility");
            let web_dir = ctx.path("apps/weaver-web");
            let mut check = ctx.command_in("node", &web_dir);
            check.arg("scripts/check-graphql-schema-compat.mjs");
            check.arg(&previous_schema_path);
            check.arg(&current_schema_path);
            if graphql.dangerous {
                check.arg("--allow-dangerous");
            }
            if graphql.breaking {
                check.arg("--allow-breaking");
            }
            match run_streaming(&mut check, prefix) {
                Ok(()) => prefixed_ok(prefix, "GraphQL API compatibility passed"),
                Err(error) if schema_breaks_allowed_for_bump(latest_tag, next_version) => {
                    warn(format!(
                        "GraphQL API breaking/dangerous changes detected and PERMITTED: this \
                         release raises the minor or major version (next: {next_version}). The \
                         full change list is streamed above — every break must be enumerated \
                         in the release notes. Checker result: {error:#}"
                    ));
                }
                Err(error) => {
                    return Err(error).context(
                        "GraphQL API compatibility failed for a patch release — breaking \
                         schema changes are only permitted when the minor or major version \
                         increases, or with --allow-graphql-breaking",
                    );
                }
            }
        }
        Err(error) if allow_missing_previous_graphql_schema(latest_tag) => {
            warn(format!(
                "Bootstrapping GraphQL API baseline for {next_version}; previous schema was unavailable: {error:#}"
            ));
        }
        Err(error) => {
            bail!(
                "previous release GraphQL schema is required from {GRAPHQL_API_BASELINE_VERSION} onward: {error:#}"
            );
        }
    }

    update_graphql_schema_artifact(ctx, &current_schema_path)?;
    prefixed_ok(prefix, "GraphQL schema artifact updated");
    Ok(())
}

fn read_previous_release_graphql_schema(
    ctx: &TaskContext,
    latest_tag: Option<&str>,
) -> Result<String> {
    let latest_tag =
        latest_tag.ok_or_else(|| anyhow!("no previous weaver release tag was found"))?;
    let spec = format!("{latest_tag}:{GRAPHQL_SCHEMA_ARTIFACT}");
    let mut show = ctx.command_in("git", &ctx.repo_root);
    show.args(["show", &spec]);
    run_capture(&mut show)
        .with_context(|| format!("failed to read {GRAPHQL_SCHEMA_ARTIFACT} from {latest_tag}"))
}

// Bootstrapping is only allowed while every tagged release predates the
// baseline, i.e. no release has shipped the schema artifact yet. Once one
// has, a missing artifact means the previous release regressed and the gate
// fails instead of silently re-baselining.
fn allow_missing_previous_graphql_schema(latest_tag: Option<&str>) -> bool {
    let Some(tag) = latest_tag else {
        return true;
    };
    let Ok(previous) = Version::parse(tag.trim_start_matches("weaver-v")) else {
        return true;
    };
    previous < graphql_api_baseline_version()
}

fn graphql_api_baseline_version() -> Version {
    Version::parse(GRAPHQL_API_BASELINE_VERSION)
        .expect("GraphQL API baseline version should be valid semver")
}

// Breaking/dangerous GraphQL schema changes are permitted only when the
// release raises the minor or major version (e.g. 0.7.x → 0.8.0 — a major
// weaver release under 0.x versioning); patch releases keep the hard
// compatibility failure.
fn schema_breaks_allowed_for_bump(latest_tag: Option<&str>, next_version: &Version) -> bool {
    let Some(tag) = latest_tag else {
        return false;
    };
    let Ok(previous) = Version::parse(tag.trim_start_matches("weaver-v")) else {
        return false;
    };
    next_version.major > previous.major
        || (next_version.major == previous.major && next_version.minor > previous.minor)
}

fn update_graphql_schema_artifact(ctx: &TaskContext, current_schema_path: &Path) -> Result<()> {
    let artifact = ctx.path(GRAPHQL_SCHEMA_ARTIFACT);
    if let Some(parent) = artifact.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    fs::copy(current_schema_path, &artifact).with_context(|| {
        format!(
            "failed to copy {} to {}",
            current_schema_path.display(),
            artifact.display()
        )
    })?;
    Ok(())
}

fn maybe_add_changed_graphql_schema_artifact(
    ctx: &TaskContext,
    changed: &mut Vec<PathBuf>,
) -> Result<()> {
    let artifact = ctx.path(GRAPHQL_SCHEMA_ARTIFACT);
    if changed_file(ctx, &artifact)? && !changed.iter().any(|path| path == &artifact) {
        changed.push(artifact);
    }
    Ok(())
}

fn run_weaver_web_audit(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    let web_dir = ctx.path("apps/weaver-web");
    prefixed_step(prefix, "Running npm audit fix");
    let mut audit = ctx.command_in("npm", &web_dir);
    audit.args(["audit", "fix"]);
    run_streaming(&mut audit, prefix)?;
    prefixed_ok(prefix, "npm audit fix complete");
    Ok(())
}

fn run_weaver_web_lint(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    let web_dir = ctx.path("apps/weaver-web");
    prefixed_step(prefix, "Running TypeScript + ESLint");
    let mut lint = ctx.command_in("npm", &web_dir);
    lint.args(["run", "lint"]);
    run_streaming(&mut lint, prefix)?;
    prefixed_ok(prefix, "Web lint passed");

    prefixed_step(prefix, "Running Prettier format check");
    let mut format_check = ctx.command_in("npm", &web_dir);
    format_check.args(["run", "format:check"]);
    run_streaming(&mut format_check, prefix)?;
    prefixed_ok(prefix, "Web format check passed");

    prefixed_step(prefix, "Running web unit tests");
    let mut unit_tests = ctx.command_in("npm", &web_dir);
    unit_tests.arg("test");
    run_streaming(&mut unit_tests, prefix)?;
    prefixed_ok(prefix, "Web unit tests passed");

    prefixed_step(prefix, "Running GraphQL compatibility checker tests");
    let mut graphql_compat_tests = ctx.command_in("npm", &web_dir);
    graphql_compat_tests.args(["run", "test:graphql-compat"]);
    run_streaming(&mut graphql_compat_tests, prefix)?;
    prefixed_ok(prefix, "GraphQL compatibility checker tests passed");
    Ok(())
}

fn run_weaver_web_build(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    let web_dir = ctx.path("apps/weaver-web");
    prefixed_step(prefix, "Running web build");
    let mut build = ctx.command_in("npm", &web_dir);
    build.args(["run", "build"]);
    run_streaming(&mut build, prefix)?;
    prefixed_ok(prefix, "Web build passed");
    Ok(())
}

fn release_allowed_cargo_audit_ids() -> Result<Vec<&'static str>> {
    let today = stamp::utc_now().date();
    let mut ids = Vec::with_capacity(RELEASE_ALLOWED_CARGO_AUDIT_IDS.len());
    for advisory in RELEASE_ALLOWED_CARGO_AUDIT_IDS {
        let expires_on = Date::strptime("%Y-%m-%d", advisory.expires_on)
            .with_context(|| format!("invalid expiry for {}", advisory.id))?;
        if today > expires_on {
            bail!(
                "cargo audit allowlist entry {} expired on {}: {}",
                advisory.id,
                advisory.expires_on,
                advisory.reason
            );
        }
        ids.push(advisory.id);
    }
    Ok(ids)
}

fn run_cargo_audit_validation(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    prefixed_step(prefix, "Running cargo audit");
    if !command_available("cargo-audit")? {
        warn("cargo-audit not installed — installing");
        let mut install = ctx.command_in("cargo", &ctx.repo_root);
        install.args(["install", "--locked", "cargo-audit"]);
        run_streaming(&mut install, prefix)?;
    }
    let mut audit = ctx.command_in("cargo", &ctx.repo_root);
    audit.arg("audit");
    let allowed_advisories = release_allowed_cargo_audit_ids()?;
    for advisory in allowed_advisories {
        audit.args(["--ignore", advisory]);
    }
    run_streaming(&mut audit, prefix)?;
    prefixed_ok(prefix, "cargo audit passed");
    Ok(())
}

fn run_weaver_rust_audit(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    prefixed_step(prefix, "Updating workspace packages in Cargo.lock");
    let mut update = ctx.command_in("cargo", &ctx.repo_root);
    update.args(["update", "--workspace"]);
    run_streaming(&mut update, prefix)?;
    prefixed_ok(prefix, "Cargo.lock updated");

    run_cargo_audit_validation(ctx, prefix)
}

fn run_weaver_rust_fmt(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    prefixed_step(prefix, "Running cargo fmt --all");
    let mut fmt_fix = ctx.command_in("cargo", &ctx.repo_root);
    fmt_fix.args(["fmt", "--all"]);
    run_streaming(&mut fmt_fix, prefix)?;
    prefixed_ok(prefix, "cargo fmt complete");

    prefixed_step(prefix, "Running cargo fmt --all --check");
    let mut fmt = ctx.command_in("cargo", &ctx.repo_root);
    fmt.args(["fmt", "--all", "--check"]);
    run_streaming(&mut fmt, prefix)?;
    prefixed_ok(prefix, "cargo fmt passed");
    Ok(())
}

// Clippy, then the test suite: the costliest check runs last, as in Scryer's
// release.
fn run_weaver_rust_heavy_validation(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    run_weaver_ci_clippy_validation(ctx, "[clippy] ")?;
    ensure_cargo_nextest(ctx, prefix)?;
    run_weaver_nextest_validation(ctx, "[nextest] ")?;
    prefixed_ok(prefix, "Clippy and nextest passed");
    Ok(())
}

fn ensure_cargo_nextest(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    if !command_available("cargo-nextest")? {
        warn("cargo-nextest not installed — installing");
        let mut install = ctx.command_in("cargo", &ctx.repo_root);
        install.args(["install", "--locked", "cargo-nextest"]);
        run_streaming(&mut install, prefix)?;
    }
    Ok(())
}

fn run_weaver_nextest_validation(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    prefixed_step(
        prefix,
        "Running cargo nextest run --workspace --locked --no-fail-fast",
    );
    let mut nextest = ctx.command_in("cargo", &ctx.repo_root);
    nextest.args([
        "nextest",
        "run",
        "--workspace",
        "--locked",
        "--no-fail-fast",
    ]);
    run_streaming(&mut nextest, prefix)?;
    prefixed_ok(prefix, "Rust tests passed");
    Ok(())
}

fn run_weaver_ci_clippy_validation(ctx: &TaskContext, prefix: &'static str) -> Result<()> {
    prefixed_step(
        prefix,
        "Running host and Windows clippy for the whole workspace",
    );
    let mut clippy = ctx.command_in("cargo", &ctx.repo_root);
    clippy.args(["xtask", "ci", "clippy"]);
    run_streaming(&mut clippy, prefix)?;
    prefixed_ok(prefix, "Clippy passed");
    Ok(())
}

fn log_target_for_component(component: &str) -> String {
    let component = component.replace('-', "_");
    match component.as_str() {
        "app" | "weaver" => "weaver".to_string(),
        "api" | "server_api" | "serverapi" => "weaver_server_api".to_string(),
        "core" | "server_core" | "servercore" | "scheduler" => "weaver_server_core".to_string(),
        "nntp" | "nzb" | "yenc" | "par2" | "rar" => format!("weaver_{component}"),
        "auth" | "bandwidth" | "categories" | "history" | "ingest" | "jobs" | "operations"
        | "persistence" | "pipeline" | "rss" | "runtime" | "servers" | "settings" => {
            format!("weaver_server_core::{component}")
        }
        _ => format!("weaver_server_core::{component}"),
    }
}

fn build_rust_log(spec: Option<&str>) -> String {
    let mut rust_log = "info,weaver::pipeline=debug".to_string();
    let Some(spec) = spec.filter(|value| !value.is_empty()) else {
        return rust_log;
    };

    let Some((level, targets)) = spec.split_once(':') else {
        return spec.to_string();
    };
    if targets == "all" {
        return level.to_string();
    }
    for target in targets.split(',').filter(|value| !value.is_empty()) {
        if target.contains("::") || target.contains('.') {
            rust_log.push(',');
            rust_log.push_str(target);
            rust_log.push('=');
            rust_log.push_str(level);
        } else {
            rust_log.push(',');
            rust_log.push_str(&log_target_for_component(target));
            rust_log.push('=');
            rust_log.push_str(level);
        }
    }
    rust_log
}

fn stop_port(port: u16) -> Result<()> {
    let mut lsof = Command::new("lsof");
    lsof.args([&format!("-tiTCP:{port}"), "-sTCP:LISTEN"]);
    let output = lsof.output()?;
    let pids = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    if pids.is_empty() {
        return Ok(());
    }

    println!("==> Stopping listener(s) on port {port}...");
    let mut kill = Command::new("kill");
    kill.args(&pids);
    let _ = run_status(&mut kill);
    thread::sleep(std::time::Duration::from_secs(1));

    let mut lsof = Command::new("lsof");
    lsof.args([&format!("-tiTCP:{port}"), "-sTCP:LISTEN"]);
    let output = lsof.output()?;
    let stubborn = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    if !stubborn.is_empty() {
        println!("    Port {port} still busy, sending SIGKILL...");
        let mut kill = Command::new("kill");
        kill.arg("-9").args(&stubborn);
        let _ = run_status(&mut kill);
        thread::sleep(std::time::Duration::from_secs(1));
    }
    Ok(())
}

fn wait_for_backend(child: &mut Child, port: u16, log_path: &Path) -> Result<()> {
    for _ in 0..60 {
        // `kill -0` succeeds on a child that exited and was not reaped, and
        // a leftover listener would then answer for it below.
        if child.try_wait()?.is_some() {
            let tail = tail_file(log_path, 50)?;
            bail!(
                "Weaver failed to start. Tail of {}:\n{tail}",
                log_path.display()
            );
        }
        // Only the exit status matters: the page body and the refused
        // connections of a backend still starting are noise, and a real
        // failure is reported with the log tail below.
        let status = Command::new("curl")
            .args(["-fs", &format!("http://127.0.0.1:{port}/")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()?;
        if status.success() {
            return Ok(());
        }
        thread::sleep(std::time::Duration::from_secs(1));
    }

    let tail = tail_file(log_path, 50)?;
    bail!(
        "Timed out waiting for Weaver on http://127.0.0.1:{port}/. Tail of {}:\n{tail}",
        log_path.display()
    )
}

#[cfg(unix)]
fn configure_own_process_group(command: &mut Command) {
    unsafe {
        command.pre_exec(|| {
            if libc::setpgid(0, 0) == 0 {
                Ok(())
            } else {
                Err(io::Error::last_os_error())
            }
        });
    }
}

#[cfg(not(unix))]
fn configure_own_process_group(_command: &mut Command) {}

#[cfg(unix)]
fn install_backend_signal_forwarder(process_id: u32) -> Result<SignalForwarder> {
    let process_group = i32::try_from(process_id)
        .map_err(|_| anyhow!("process id overflow while installing signal forwarder"))?;
    SIGNAL_FORWARD_PROCESS_GROUP.store(process_group, Ordering::Relaxed);

    let action = forward_backend_sigaction();
    let mut previous_sigint = unsafe { std::mem::zeroed() };
    let mut previous_sigterm = unsafe { std::mem::zeroed() };
    let mut previous_sighup = unsafe { std::mem::zeroed() };

    // The backend has its own process group, so a closed terminal's hangup
    // reaches it only through this forwarder.
    unsafe {
        if libc::sigaction(libc::SIGINT, &action, &mut previous_sigint) != 0 {
            return Err(io::Error::last_os_error()).context("failed to install SIGINT forwarder");
        }
        if libc::sigaction(libc::SIGTERM, &action, &mut previous_sigterm) != 0 {
            let _ = libc::sigaction(libc::SIGINT, &previous_sigint, std::ptr::null_mut());
            return Err(io::Error::last_os_error()).context("failed to install SIGTERM forwarder");
        }
        if libc::sigaction(libc::SIGHUP, &action, &mut previous_sighup) != 0 {
            let _ = libc::sigaction(libc::SIGINT, &previous_sigint, std::ptr::null_mut());
            let _ = libc::sigaction(libc::SIGTERM, &previous_sigterm, std::ptr::null_mut());
            return Err(io::Error::last_os_error()).context("failed to install SIGHUP forwarder");
        }
    }

    Ok(SignalForwarder {
        previous_sigint,
        previous_sigterm,
        previous_sighup,
    })
}

#[cfg(not(unix))]
fn install_backend_signal_forwarder(_process_id: u32) -> Result<SignalForwarder> {
    Ok(SignalForwarder)
}

fn terminate_process_group(child: &mut Child) {
    #[cfg(unix)]
    {
        let process_id = child.id();
        let _ = signal_process_group(process_id, libc::SIGINT);
        if wait_for_child_exit(child, BACKEND_SHUTDOWN_GRACE_PERIOD) {
            return;
        }
        let _ = signal_process_group(process_id, libc::SIGKILL);
        let _ = child.wait();
    }

    #[cfg(not(unix))]
    {
        let _ = child.kill();
        let _ = child.wait();
    }
}

#[cfg(unix)]
fn wait_for_child_exit(backend: &mut Child, timeout: StdDuration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        match backend.try_wait() {
            Ok(Some(_)) => return true,
            Ok(None) if Instant::now() < deadline => {
                thread::sleep(StdDuration::from_millis(100));
            }
            Ok(None) => return false,
            Err(_) => return false,
        }
    }
}

#[cfg(unix)]
fn signal_process_group(process_id: u32, signal: i32) -> io::Result<()> {
    let process_group = i32::try_from(process_id)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "process id overflow"))?;
    let result = unsafe { libc::kill(-process_group, signal) };
    if result == 0 {
        return Ok(());
    }

    let error = io::Error::last_os_error();
    if matches!(error.raw_os_error(), Some(libc::ESRCH)) {
        return Ok(());
    }
    Err(error)
}

#[cfg(unix)]
extern "C" fn forward_backend_signal(signal: i32) {
    let process_group = SIGNAL_FORWARD_PROCESS_GROUP.load(Ordering::Relaxed);
    if process_group > 0 {
        unsafe {
            let _ = libc::kill(-process_group, signal);
        }
    }
}

#[cfg(unix)]
fn forward_backend_sigaction() -> libc::sigaction {
    let mut action = unsafe { std::mem::zeroed::<libc::sigaction>() };
    unsafe {
        libc::sigemptyset(&mut action.sa_mask);
    }
    action.sa_flags = 0;
    action.sa_sigaction = forward_backend_signal as *const () as usize;
    action
}

// How the backend announces the code its first-run setup page asks for. It
// writes it to stderr only, never to tracing: a banner row in text logs, the
// message of one record in JSON logs. The code follows the marker as two
// equal groups joined by a hyphen, `K7PM-2XQR`. The server owns the length
// (`SETUP_CODE_LENGTH` in weaver-server-core); xtask does not build against
// that crate, so it takes whatever pair of equal groups follows the marker
// rather than repeating the number.
const SETUP_CODE_PREFIX: &str = "Weaver one-time setup code: ";

fn parse_setup_code_line(line: &str) -> Option<&str> {
    let (_, rest) = line.split_once(SETUP_CODE_PREFIX)?;
    let end = rest
        .find(|next: char| !next.is_ascii_alphanumeric() && next != '-')
        .unwrap_or(rest.len());
    let code = &rest[..end];
    let (first, second) = code.split_once('-')?;
    let group = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric());
    (group(first) && group(second) && first.len() == second.len()).then_some(code)
}

// The setup code a backend wrote to its log after `offset`. Skipping what
// came before keeps the bootstrap run's code, which died with it, out.
fn read_setup_code(log_path: &Path, offset: u64) -> Result<Option<String>> {
    let mut log = fs::File::open(log_path)
        .with_context(|| format!("failed to open {}", log_path.display()))?;
    log.seek(SeekFrom::Start(offset))?;
    let mut content = String::new();
    log.read_to_string(&mut content)?;
    Ok(content
        .lines()
        .rev()
        .find_map(parse_setup_code_line)
        .map(str::to_string))
}

fn tail_file(path: &Path, lines: usize) -> Result<String> {
    let content = fs::read_to_string(path).unwrap_or_default();
    let collected = content.lines().rev().take(lines).collect::<Vec<_>>();
    Ok(collected.into_iter().rev().collect::<Vec<_>>().join("\n"))
}

fn load_state_encryption_key(path: &Path) -> Result<Option<String>> {
    if !path.exists() {
        return Ok(None);
    }
    let key = fs::read_to_string(path)?
        .replace(['\r', '\n'], "")
        .trim()
        .to_string();
    Ok((!key.is_empty()).then_some(key))
}

fn ensure_state_encryption_key(key_path: &Path, db_path: &Path) -> Result<String> {
    if let Ok(env_key) = std::env::var("WEAVER_ENCRYPTION_KEY") {
        let env_key = env_key.trim().to_string();
        if !env_key.is_empty() {
            return Ok(env_key);
        }
    }

    if let Some(key) = load_state_encryption_key(key_path)? {
        return Ok(key);
    }

    if db_path.exists() {
        bail!(
            "dev state database exists at {} but no encryption key was found at {}; set \
             WEAVER_ENCRYPTION_KEY to the original key or rerun with `cargo xtask serve --clean` \
             to rebuild the dev database",
            db_path.display(),
            key_path.display()
        );
    }

    let mut key_bytes = [0u8; 32];
    getrandom::fill(&mut key_bytes).context("failed to generate dev encryption key")?;
    let key = BASE64_STANDARD.encode(key_bytes);
    if let Some(parent) = key_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(key_path, format!("{key}\n"))
        .with_context(|| format!("failed to write {}", key_path.display()))?;
    Ok(key)
}

fn local_agent_api_key_path(state_dir: &Path) -> PathBuf {
    std::env::var_os("WEAVER_DEV_AGENT_API_KEY_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| state_dir.join(LOCAL_AGENT_API_KEY_FILENAME))
}

fn strip_trailing_line_endings(value: String) -> String {
    value.trim_end_matches(['\r', '\n']).to_string()
}

fn load_local_agent_api_key(path: &Path) -> Result<Option<String>> {
    if !path.exists() {
        return Ok(None);
    }

    let metadata = fs::symlink_metadata(path).with_context(|| {
        format!(
            "failed to inspect local agent API key file {}",
            path.display()
        )
    })?;
    if !metadata.file_type().is_file() {
        bail!(
            "local agent API key path {} must be a regular file",
            path.display()
        );
    }

    #[cfg(unix)]
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).with_context(|| {
        format!(
            "failed to restrict local agent API key file permissions for {}",
            path.display()
        )
    })?;

    let key =
        strip_trailing_line_endings(fs::read_to_string(path).with_context(|| {
            format!("failed to read local agent API key file {}", path.display())
        })?);
    if key.is_empty() {
        bail!("local agent API key file {} is empty", path.display());
    }

    Ok(Some(key))
}

fn generate_local_agent_api_key() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).context("failed to generate local agent API key")?;
    Ok(format!("wvr_{}", hex::encode(bytes)))
}

fn write_local_agent_api_key(path: &Path, key: &str) -> Result<()> {
    if let Some(parent) = path.parent().filter(|parent| !parent.is_empty()) {
        fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create local agent API key directory {}",
                parent.display()
            )
        })?;
    }

    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(path).with_context(|| {
        format!(
            "failed to create local agent API key file {}",
            path.display()
        )
    })?;
    writeln!(file, "{key}").with_context(|| {
        format!(
            "failed to write local agent API key file {}",
            path.display()
        )
    })?;
    file.sync_all()
        .with_context(|| format!("failed to sync local agent API key file {}", path.display()))?;
    Ok(())
}

fn ensure_local_agent_api_key(path: &Path) -> Result<String> {
    if let Some(key) = load_local_agent_api_key(path)? {
        return Ok(key);
    }

    let key = generate_local_agent_api_key()?;
    write_local_agent_api_key(path, &key)?;
    Ok(key)
}

fn hash_local_agent_api_key(key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    hex::encode(hasher.finalize())
}

fn provision_local_agent_api_key(db_path: &Path, key: &str) -> Result<()> {
    let key_hash = hash_local_agent_api_key(key);
    let mut existing = Command::new("sqlite3");
    existing.args([
        "-noheader",
        db_path
            .to_str()
            .ok_or_else(|| anyhow!("database path is not UTF-8"))?,
        &format!("SELECT name FROM api_keys WHERE key_hash = X'{key_hash}';"),
    ]);
    let existing_name = run_capture(&mut existing)?.trim().to_string();
    if !existing_name.is_empty() && existing_name != LOCAL_AGENT_API_KEY_NAME {
        bail!(
            "local agent API key file maps to an existing non-local API key; \
             choose a different WEAVER_DEV_AGENT_API_KEY_FILE or replace the file"
        );
    }

    let now = Timestamp::now().as_millisecond();
    let sql = format!(
        "BEGIN IMMEDIATE; \
         DELETE FROM api_keys WHERE name = '{LOCAL_AGENT_API_KEY_NAME}' AND key_hash != X'{key_hash}'; \
         INSERT INTO api_keys (name, key_hash, scope, created_at) \
         VALUES ('{LOCAL_AGENT_API_KEY_NAME}', X'{key_hash}', '{LOCAL_AGENT_API_KEY_SCOPE}', {now}) \
         ON CONFLICT(key_hash) DO UPDATE SET scope = excluded.scope; \
         COMMIT;"
    );
    let mut provision = Command::new("sqlite3");
    provision.arg(db_path).arg(sql);
    run_checked(&mut provision)
}

fn reset_serve_database(db_path: &Path) -> Result<()> {
    let cleanup_targets = [
        db_path.to_path_buf(),
        PathBuf::from(format!("{}-wal", db_path.display())),
        PathBuf::from(format!("{}-shm", db_path.display())),
    ];

    step(format!(
        "Removing xtask serve database files under {}",
        db_path.display()
    ));
    for path in cleanup_targets {
        if path.exists() {
            fs::remove_file(&path)
                .with_context(|| format!("failed to remove {}", path.display()))?;
        }
    }
    ok("xtask serve database reset");
    Ok(())
}

fn ensure_frontend_dependencies(ctx: &TaskContext, web_dir: &Path) -> Result<()> {
    step("Syncing frontend dependencies for Vite dev server");
    let mut install = ctx.command_in("npm", web_dir);
    install.args(["install", "--no-fund", "--no-audit"]);
    run_status(&mut install).with_context(|| {
        format!(
            "failed to install frontend dependencies in {}",
            web_dir.display()
        )
    })?;
    ok("Frontend dependencies are up to date");
    Ok(())
}

fn build_frontend_assets(ctx: &TaskContext, web_dir: &Path) -> Result<()> {
    step("Building frontend assets for the embedded UI");
    let mut build = ctx.command_in("npm", web_dir);
    build.args(["run", "build"]);
    run_status(&mut build)
        .with_context(|| format!("failed to build frontend assets in {}", web_dir.display()))?;
    ok("Frontend assets are up to date");
    Ok(())
}

// A production build of the web UI that rebuilds whenever its source changes.
// A debug or e2e backend reads the embedded assets from disk, so it serves
// each rebuild as it lands.
fn spawn_frontend_watch(ctx: &TaskContext, web_dir: &Path, log_path: &Path) -> Result<Child> {
    if let Some(parent) = log_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(log_path, "")?;
    let log = OpenOptions::new().append(true).open(log_path)?;
    let log_err = log.try_clone()?;
    let mut watch = ctx.command_in("npm", web_dir);
    configure_own_process_group(&mut watch);
    // Earlier chunks stay on disk, so a page loaded before a rebuild can still
    // open the routes it has not loaded yet.
    watch
        .args(["run", "build", "--", "--watch", "--emptyOutDir=false"])
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    watch.spawn().with_context(|| {
        format!(
            "failed to start the frontend watch build in {}",
            web_dir.display()
        )
    })
}

fn seed_runtime_dirs(db_path: &Path, data_dir: &Path) -> Result<()> {
    let intermediate_dir = data_dir.join("intermediate");
    let complete_dir = data_dir.join("complete");
    fs::create_dir_all(&intermediate_dir)?;
    fs::create_dir_all(&complete_dir)?;

    let escape = |value: &Path| value.display().to_string().replace('\'', "''");
    let sql = format!(
        "INSERT INTO settings(key, value) VALUES ('data_dir', '{data_dir}') \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value; \
         INSERT INTO settings(key, value) VALUES ('intermediate_dir', '{intermediate_dir}') \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value; \
         INSERT INTO settings(key, value) VALUES ('complete_dir', '{complete_dir}') \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value;",
        data_dir = escape(data_dir),
        intermediate_dir = escape(&intermediate_dir),
        complete_dir = escape(&complete_dir),
    );

    let mut command = Command::new("sqlite3");
    command.arg(db_path).arg(sql);
    run_checked(&mut command)
}

fn bootstrap_state_dir(
    ctx: &TaskContext,
    backend_binary: &Path,
    state_dir: &Path,
    backend_port: u16,
    backend_log: &Path,
    encryption_key: Option<&str>,
) -> Result<()> {
    if state_dir.join("weaver.db").exists() {
        return Ok(());
    }

    step(format!(
        "Bootstrapping dev state in {}",
        state_dir.display()
    ));
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(backend_log)?;
    let log_err = log.try_clone()?;
    let mut child = ctx.command(backend_binary);
    child
        .env("RUST_LOG", "warn")
        .args([
            "--config",
            &state_dir.display().to_string(),
            "serve",
            "--port",
            &backend_port.to_string(),
        ])
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    if let Some(key) = encryption_key {
        child.env("WEAVER_ENCRYPTION_KEY", key);
    }
    let mut child = child.spawn()?;
    wait_for_backend(&mut child, backend_port, backend_log)?;
    let _ = child.kill();
    let _ = child.wait();
    Ok(())
}

fn run_serve(ctx: &TaskContext, args: ServeArgs) -> Result<()> {
    require_command("npm")?;
    require_command("sqlite3")?;
    let web_dir = ctx.path("apps/weaver-web");
    ensure_frontend_dependencies(ctx, &web_dir)?;
    build_frontend_assets(ctx, &web_dir)?;
    let backend_port = std::env::var("WEAVER_DEV_BACKEND_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(9090);
    let frontend_port = std::env::var("WEAVER_DEV_FRONTEND_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(5173);
    let backend_log = PathBuf::from(
        std::env::var("WEAVER_DEV_BACKEND_LOG")
            .unwrap_or_else(|_| "/tmp/weaver-dev-backend.log".to_string()),
    );
    let frontend_build_log = PathBuf::from(
        std::env::var("WEAVER_DEV_FRONTEND_BUILD_LOG")
            .unwrap_or_else(|_| "/tmp/weaver-dev-frontend-build.log".to_string()),
    );
    let state_dir = PathBuf::from(
        std::env::var("WEAVER_DEV_STATE_DIR")
            .unwrap_or_else(|_| ctx.path("tmp/dev-instance").display().to_string()),
    );
    let state_key_file = state_dir.join("encryption.key");
    let local_agent_key_file = local_agent_api_key_path(&state_dir);
    let rust_log = build_rust_log(args.target.as_deref());
    let cargo_profile = args.cargo_profile();
    let backend_relative_path = cargo_profile
        .map(|profile| format!("target/{profile}/weaver"))
        .unwrap_or_else(|| "target/debug/weaver".to_string());
    let backend_binary = ctx.path(&backend_relative_path);
    let backend_url = format!("http://127.0.0.1:{backend_port}");
    let frontend_url = format!("http://127.0.0.1:{frontend_port}");
    let vite_use_polling =
        std::env::var("WEAVER_VITE_USE_POLLING").unwrap_or_else(|_| "true".to_string());
    let vite_poll_interval =
        std::env::var("WEAVER_VITE_POLL_INTERVAL_MS").unwrap_or_else(|_| "250".to_string());
    let diagnostics_enabled =
        std::env::var("WEAVER_ENABLE_DIAGNOSTICS").unwrap_or_else(|_| "0".to_string());
    let local_rustflags = host_local_rustflags();

    let keep_data = std::env::var("WEAVER_DEV_KEEP_DATA")
        .map(|value| value == "1")
        .unwrap_or(false);
    let data_dir = if let Ok(data_dir) = std::env::var("WEAVER_DEV_DATA_DIR") {
        (PathBuf::from(data_dir), None)
    } else {
        fs::create_dir_all(ctx.path("tmp"))?;
        for entry in fs::read_dir(ctx.path("tmp"))? {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && entry.file_name().to_string_lossy().starts_with("dev-data.")
            {
                let _ = fs::remove_dir_all(entry.path());
            }
        }
        let temp = tempfile::Builder::new()
            .prefix("dev-data.")
            .tempdir_in(ctx.path("tmp"))?;
        (temp.path().to_path_buf(), Some(temp))
    };
    let (data_dir, temp_dir) = data_dir;

    stop_port(backend_port)?;
    stop_port(frontend_port)?;

    if let Some(parent) = backend_log.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&backend_log, "")?;
    fs::create_dir_all(&state_dir)?;

    let db_path = state_dir.join("weaver.db");
    if args.clean {
        reset_serve_database(&db_path)?;
    }

    let encryption_key = ensure_state_encryption_key(&state_key_file, &db_path)?;
    step("Building Weaver backend");
    let profile_display = cargo_profile.map_or_default(|profile| format!(" --profile {profile}"));
    println!("   Rust build: cargo build --locked -p weaver{profile_display}");
    let mut build = ctx.command_in("cargo", &ctx.repo_root);
    build
        .env("WEAVER_ENABLE_DIAGNOSTICS", &diagnostics_enabled)
        .env("RUSTFLAGS", &local_rustflags);
    build.args(["build", "--locked", "-p", "weaver"]);
    if let Some(profile) = cargo_profile {
        build.args(["--profile", profile]);
    }
    run_checked(&mut build)?;

    bootstrap_state_dir(
        ctx,
        &backend_binary,
        &state_dir,
        backend_port,
        &backend_log,
        Some(encryption_key.as_str()),
    )?;
    let local_agent_api_key = ensure_local_agent_api_key(&local_agent_key_file)?;
    provision_local_agent_api_key(&db_path, &local_agent_api_key)?;
    seed_runtime_dirs(&db_path, &data_dir)?;

    step(format!(
        "Starting Weaver backend from {} on :{backend_port}",
        backend_binary.display()
    ));
    println!("   Vite dev server: {frontend_url}");
    println!("   Vite file watch: polling={vite_use_polling} interval_ms={vite_poll_interval}");
    println!("   State: {}", state_dir.display());
    println!("   Data: {}", data_dir.display());
    println!("   Diagnostics enabled: {diagnostics_enabled}");
    println!(
        "   Torrents: WEAVER_TORRENTS={}",
        std::env::var("WEAVER_TORRENTS").unwrap_or_else(|_| "1".into())
    );
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&backend_log)?;
    let log_offset = log.metadata()?.len();
    let log_err = log.try_clone()?;
    let mut backend = ctx.command(&backend_binary);
    configure_own_process_group(&mut backend);
    backend
        .env("RUST_LOG", &rust_log)
        .args([
            "--config",
            &state_dir.display().to_string(),
            "serve",
            "--port",
            &backend_port.to_string(),
        ])
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    backend.env("WEAVER_ENCRYPTION_KEY", &encryption_key);
    // Torrents are on for a dev server unless the shell says otherwise.
    if std::env::var_os("WEAVER_TORRENTS").is_none() {
        backend.env("WEAVER_TORRENTS", "1");
    }
    if args.otp {
        backend.env("WEAVER_REQUIRE_SETUP_CODE", "1");
    }
    let mut backend = backend.spawn()?;
    let backend_pid = backend.id();
    let backend_signal_forwarder = install_backend_signal_forwarder(backend_pid)?;
    if let Err(error) = wait_for_backend(&mut backend, backend_port, &backend_log) {
        backend_signal_forwarder.uninstall();
        terminate_process_group(&mut backend);
        if !keep_data {
            drop(temp_dir);
        }
        return Err(error);
    }

    // The backend prints the code while it builds its routes, so it is in the
    // log by the time the backend answers.
    let setup_code = read_setup_code(&backend_log, log_offset)?;

    // A release backend embedded the assets when it was compiled, so a
    // rebuild would never reach it.
    let mut frontend_watch = None;
    if !args.production_build {
        match spawn_frontend_watch(ctx, &web_dir, &frontend_build_log) {
            Ok(watch) => frontend_watch = Some(watch),
            Err(error) => {
                backend_signal_forwarder.uninstall();
                terminate_process_group(&mut backend);
                if !keep_data {
                    drop(temp_dir);
                }
                return Err(error);
            }
        }
    }

    println!("==> Weaver backend ready");
    println!("    Backend:  {backend_url}");
    println!("    Frontend: {frontend_url}");
    if frontend_watch.is_some() {
        println!(
            "    Production build: {backend_url}, rebuilt on change (tail -f {})",
            frontend_build_log.display()
        );
    }
    println!("    State:    {}", state_dir.display());
    println!("    Data:     {}", data_dir.display());
    println!("    Log:      tail -f {}", backend_log.display());
    if let Some(code) = &setup_code {
        println!("    Setup code: {code}");
    }
    println!(
        "    Local agent API key (Admin): {}",
        local_agent_key_file.display()
    );
    println!(
        "    Agent setup: export WEAVER_API_KEY_FILE={}",
        local_agent_key_file.display()
    );
    println!();
    println!("==> Starting Vite dev server with live updates...");

    let mut vite = ctx.command_in("npm", &web_dir);
    vite.env("WEAVER_DEV_PROXY_TARGET", &backend_url)
        .env("WEAVER_ENABLE_DIAGNOSTICS", &diagnostics_enabled)
        .env("WEAVER_VITE_USE_POLLING", &vite_use_polling)
        .env("WEAVER_VITE_POLL_INTERVAL_MS", &vite_poll_interval)
        .args([
            "run",
            "dev",
            "--",
            "--host",
            "0.0.0.0",
            "--port",
            &frontend_port.to_string(),
        ]);
    let result = run_status(&mut vite);

    if let Some(watch) = frontend_watch.as_mut() {
        terminate_process_group(watch);
    }
    backend_signal_forwarder.uninstall();
    terminate_process_group(&mut backend);
    if !keep_data {
        drop(temp_dir);
    }

    result?;
    Ok(())
}

fn run_deploy_local(ctx: &TaskContext, args: DeployLocalArgs) -> Result<()> {
    let port = args.port;
    let log_file = if port == 9090 {
        PathBuf::from("/tmp/weaver.log")
    } else {
        PathBuf::from(format!("/tmp/weaver-{port}.log"))
    };
    let binary = ctx.path("target/release/weaver");
    let debug_binary = ctx.path("target/debug/weaver");
    let local_binaries = vec![binary.clone(), debug_binary];
    let pid_file = if port == 9090 {
        ctx.path("tmp/weaver-local.pid")
    } else {
        ctx.repo_root.join(format!("tmp/weaver-local-{port}.pid"))
    };
    let rust_log = build_rust_log(args.target.as_deref());
    let config_file = ctx.path("weaver.toml");
    let backup_dir = ctx.path("tmp/config-backups");
    let mut port_probe = PortProbeState::default();

    if config_file.exists() {
        fs::create_dir_all(&backup_dir)?;
        let backup = backup_dir.join(format!(
            "weaver.toml.{}",
            stamp::for_file(&stamp::utc_now())
        ));
        fs::copy(&config_file, backup)?;
        let mut backups = fs::read_dir(&backup_dir)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        backups.sort();
        backups.reverse();
        for stale in backups.into_iter().skip(5) {
            let _ = fs::remove_file(stale);
        }
    }

    println!("==> Stopping existing weaver on port {port}...");
    if let Some(pid) = fs::read_to_string(&pid_file)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        && let Some(command_line) = read_pid_command_line(&pid)?
        && command_matches_local_weaver(&command_line, &local_binaries)
    {
        signal_pids(ctx, &[pid], None)?;
    }

    let initial_port_pids = list_port_pids(ctx, port, &mut port_probe)?;
    let mut weaver_port_pids = BTreeSet::new();
    let mut foreign_port_owners = Vec::new();
    for pid in initial_port_pids {
        match read_pid_command_line(&pid)? {
            Some(command_line) if command_matches_local_weaver(&command_line, &local_binaries) => {
                weaver_port_pids.insert(pid);
            }
            Some(command_line) => foreign_port_owners.push((pid, command_line)),
            None => foreign_port_owners.push((pid, "<unknown command>".to_string())),
        }
    }
    if !foreign_port_owners.is_empty() {
        let owners = foreign_port_owners
            .into_iter()
            .map(|(pid, command)| format!("pid {pid}: {command}"))
            .collect::<Vec<_>>()
            .join("\n");
        bail!(
            "Refusing to stop non-Weaver process(es) on port {port}.\n{owners}\nFree the port or choose a different --port before running deploy local."
        );
    }
    let weaver_port_pids = weaver_port_pids.into_iter().collect::<Vec<_>>();
    signal_pids(ctx, &weaver_port_pids, None)?;
    thread::sleep(std::time::Duration::from_secs(1));

    let remaining_weaver_pids = list_port_pids(ctx, port, &mut port_probe)?
        .into_iter()
        .filter_map(|pid| match read_pid_command_line(&pid) {
            Ok(Some(command_line))
                if command_matches_local_weaver(&command_line, &local_binaries) =>
            {
                Some(Ok(pid))
            }
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        })
        .collect::<Result<Vec<_>>>()?;
    if !remaining_weaver_pids.is_empty() {
        println!("    Weaver still owns port {port}, sending SIGKILL...");
        signal_pids(ctx, &remaining_weaver_pids, Some("-9"))?;
        thread::sleep(std::time::Duration::from_secs(1));
    }
    let remaining_port_pids = list_port_pids(ctx, port, &mut port_probe)?;
    if !remaining_port_pids.is_empty() {
        let owners = remaining_port_pids
            .into_iter()
            .map(|pid| {
                let command =
                    read_pid_command_line(&pid)?.unwrap_or_else(|| "<unknown command>".to_string());
                Ok(format!("pid {pid}: {command}"))
            })
            .collect::<Result<Vec<_>>>()?
            .join("\n");
        bail!(
            "Port {port} is still occupied after stopping local Weaver.\n{owners}\nRefusing to kill non-Weaver processes."
        );
    }

    println!("==> Cleaning old logs...");
    fs::write(&log_file, "")?;
    if let Some(parent) = pid_file.parent() {
        fs::create_dir_all(parent)?;
    }

    if args.no_build {
        if !binary.exists() {
            bail!(
                "--no-build requested but {} is missing; run a normal `cargo xtask deploy local` first to produce the release binary",
                binary.display()
            );
        }
        println!("==> Skipping frontend and release build (--no-build)");
    } else {
        println!("==> Building frontend...");
        let mut frontend = ctx.command_in("npm", &ctx.path("apps/weaver-web"));
        frontend.args(["run", "build"]);
        run_checked(&mut frontend)?;

        println!("==> Building release...");
        let mut build = ctx.command_in("cargo", &ctx.repo_root);
        build
            .env("RUSTFLAGS", host_local_rustflags())
            .args(["build", "--release", "-p", "weaver"]);
        run_checked(&mut build)?;
    }

    println!(
        "==> Starting weaver (RUST_LOG={rust_log}, logging to {})...",
        log_file.display()
    );
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_file)?;
    let log_err = log.try_clone()?;
    let mut child = ctx.command(&binary);
    child
        .env("RUST_LOG", &rust_log)
        .arg("serve")
        .arg("--port")
        .arg(port.to_string())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    let mut child = child.spawn()?;
    let child_id = child.id();
    if let Err(error) = wait_for_backend(&mut child, port, &log_file) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }

    fs::write(&pid_file, format!("{child_id}\n"))?;
    println!("==> Weaver running (PID={child_id}, port={port})");
    println!("==> Log: tail -f {}", log_file.display());
    let preview = tail_file(&log_file, 10)?;
    if !preview.is_empty() {
        println!("{preview}");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
