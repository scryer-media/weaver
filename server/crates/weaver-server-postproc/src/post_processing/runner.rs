// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Process execution for one script.
//
// The SABnzbd and NZBGet environment contracts are the load-bearing asset here:
// the existing ecosystem of scripts runs unmodified because `SAB_*`,
// `NZBPP_*`, `NZBPO_*` and `NZBOP_*` are built exactly as those programs build
// them, and the exit codes are interpreted the same way.

use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
#[cfg(unix)]
use weaver_server_disk::store::OpenMode;
use weaver_server_disk::store::{Cause, Disk, Location};

use super::canonical;
use super::confinement::{
    self, Confinement, ConfinementInputs, ConfinementMode, ConfinementPolicy, UnconfinedCause,
};
use super::directives::{ScriptOutputEvent, parse_line, valid_parameter_name};
use super::effects::told;
use super::model::{
    DirectoryKind, OptionValue, PipelineOutcome, PostProcessingSettings, ResolvedOption,
    ScriptEventLabel, ScriptManifest, vars,
};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);
pub const DEFAULT_TERMINATION_GRACE: Duration = Duration::from_secs(10);
// A user cancellation must not inherit an arbitrarily long script shutdown grace.
const MAX_USER_CANCELLATION_GRACE: Duration = Duration::from_secs(5);
// The most of a run's output that is kept: the newest bytes, stdout and
// stderr interleaved as they arrived.
pub const MAX_SCRIPT_OUTPUT_BYTES: u64 = 32 * 1024;
// How much of a stream is read at once.
const READ_CHUNK_BYTES: usize = 8 * 1024;
// The longest line that is read for directives. Past this a line is only
// output, and only its tail is kept.
pub const MAX_LOGICAL_LINE_BYTES: usize = MAX_SCRIPT_OUTPUT_BYTES as usize + READ_CHUNK_BYTES;
const REDACTED: &[u8] = b"[REDACTED]";

const SUPERVISOR_ARG: &str = "__post-processing-supervisor";
const MAX_SUPERVISOR_REQUEST_BYTES: u64 = 2 * 1024 * 1024;

// The first line the supervisor writes: the script is being launched, and how
// it is confined, or it was withheld because it could not be. Both are one
// length.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Preamble {
    Launched(Confinement),
    Withheld(UnconfinedCause),
}

impl Preamble {
    const LAUNCHED: &[u8; 26] = b"weaver-script-launched-v2 ";
    const WITHHELD: &[u8; 26] = b"weaver-script-withheld-v2 ";
    // The word, the wire code and the line end.
    const LEN: usize = Self::LAUNCHED.len() + 2;
    // All that follows a launch line when the first process could not be
    // started after all.
    const NOT_STARTED: &[u8] = b"weaver-script-not-started-v2\n";

    fn encode(self) -> [u8; Self::LEN] {
        let (word, code) = match self {
            Self::Launched(confinement) => (Self::LAUNCHED, confinement.wire()),
            Self::Withheld(cause) => (Self::WITHHELD, cause.wire()),
        };
        let mut line = [b'\n'; Self::LEN];
        line[..word.len()].copy_from_slice(word);
        line[word.len()] = code;
        line
    }

    fn decode(line: &[u8; Self::LEN]) -> Option<Self> {
        let (word, rest) = line.split_at(Self::LAUNCHED.len());
        let &[code, b'\n'] = rest else {
            return None;
        };
        if word == Self::LAUNCHED {
            Confinement::from_wire(code).map(Self::Launched)
        } else if word == Self::WITHHELD {
            UnconfinedCause::from_wire(code).map(Self::Withheld)
        } else {
            None
        }
    }
}

fn user_cancellation_grace(grace: Duration) -> Duration {
    grace.min(MAX_USER_CANCELLATION_GRACE)
}

#[derive(Debug, Clone, Default)]
pub struct InterpreterConfig {
    pub python: Option<PathBuf>,
    pub powershell: Option<PathBuf>,
    pub batch: Option<PathBuf>,
    pub go: Option<PathBuf>,
    // The toolchain `go` belongs to, when Weaver installed it.
    pub go_root: Option<PathBuf>,
}

// A Go toolchain Weaver installed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedGo {
    pub program: PathBuf,
    pub root: PathBuf,
}

// The interpreters Weaver installed itself, as they stand now.
pub trait ManagedInterpreters: Send + Sync {
    fn python(&self) -> Option<PathBuf>;
    fn go(&self) -> Option<ManagedGo>;
}

impl InterpreterConfig {
    // The paths the operator set, then what Weaver installed. What neither
    // names is looked for by its plain name.
    pub fn resolve(
        settings: &PostProcessingSettings,
        managed: Option<&dyn ManagedInterpreters>,
    ) -> Self {
        let configured = |path: &Option<String>| path.as_ref().map(PathBuf::from);
        let (go, go_root) = match configured(&settings.go_interpreter) {
            Some(go) => (Some(go), None),
            None => managed
                .and_then(ManagedInterpreters::go)
                .map(|go| (go.program, go.root))
                .unzip(),
        };
        Self {
            python: configured(&settings.python_interpreter)
                .or_else(|| managed.and_then(ManagedInterpreters::python)),
            powershell: configured(&settings.powershell_interpreter),
            batch: configured(&settings.batch_interpreter),
            go,
            go_root,
        }
    }
}

#[derive(Debug, Clone)]
pub struct JobExecutionContext {
    pub job_id: u64,
    pub name: String,
    pub nzb_filename: String,
    pub category: Option<String>,
    pub group: Option<String>,
    pub source_url: Option<String>,
    pub working_directory: PathBuf,
    pub final_directory: PathBuf,
    pub pipeline_outcome: PipelineOutcome,
    pub par_status: i32,
    pub unpack_status: i32,
    pub compatibility: CompatibilityFacts,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum NzbgetScriptStatus {
    #[default]
    None,
    Failure,
    Success,
}

impl NzbgetScriptStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Failure => "FAILURE",
            Self::Success => "SUCCESS",
        }
    }
}

// Its `Debug` never shows the archive password.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct CompatibilityFacts {
    pub parameters: Vec<(String, String)>,
    pub marked_bad: bool,
    pub final_directory_override: Option<PathBuf>,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub health_milli: u32,
    pub critical_health_milli: u32,
    #[serde(skip)]
    pub password: Option<String>,
    pub failure_message: Option<String>,
    pub data_dir: Option<PathBuf>,
    pub intermediate_dir: Option<PathBuf>,
    pub complete_dir: Option<PathBuf>,
    pub temp_dir: Option<PathBuf>,
    pub app_dir: Option<PathBuf>,
    pub previous_script_status: NzbgetScriptStatus,
    // The job's tags, read as the script starts.
    #[serde(default)]
    pub tags: Vec<String>,
    // Whether a folder the script is handed is on a share. An event queued
    // without it is about folders on this machine.
    #[serde(default)]
    pub directory_kind: DirectoryKind,
}

impl std::fmt::Debug for CompatibilityFacts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Destructured whole, so a new field is a compile error here.
        let Self {
            parameters,
            marked_bad,
            final_directory_override,
            total_bytes,
            downloaded_bytes,
            health_milli,
            critical_health_milli,
            password,
            failure_message,
            data_dir,
            intermediate_dir,
            complete_dir,
            temp_dir,
            app_dir,
            previous_script_status,
            tags,
            directory_kind,
        } = self;
        f.debug_struct("CompatibilityFacts")
            .field("parameters", parameters)
            .field("marked_bad", marked_bad)
            .field("final_directory_override", final_directory_override)
            .field("total_bytes", total_bytes)
            .field("downloaded_bytes", downloaded_bytes)
            .field("health_milli", health_milli)
            .field("critical_health_milli", critical_health_milli)
            .field("password", &password.as_ref().map(|_| "[REDACTED]"))
            .field("failure_message", failure_message)
            .field("data_dir", data_dir)
            .field("intermediate_dir", intermediate_dir)
            .field("complete_dir", complete_dir)
            .field("temp_dir", temp_dir)
            .field("app_dir", app_dir)
            .field("previous_script_status", previous_script_status)
            .field("tags", tags)
            .field("directory_kind", directory_kind)
            .finish()
    }
}

// Which run this is, as the script itself is told.
#[derive(Clone, Default)]
pub struct RunIdentity {
    pub run_id: String,
    pub instance_id: String,
    pub instance_name: String,
    // What started it; nothing, for a run that is no instance's.
    pub trigger: Option<super::instances::InstanceTrigger>,
    // Where the script can call weaver back, and the token that lets it for
    // as long as this run lasts.
    pub api_url: Option<String>,
    pub token: Option<String>,
    // Where lines the script sends through the API join what it printed.
    pub output: OutputInjector,
}

// The token lets a script call Weaver back, so a debug print shows only
// whether there is one.
impl std::fmt::Debug for RunIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunIdentity")
            .field("run_id", &self.run_id)
            .field("instance_id", &self.instance_id)
            .field("instance_name", &self.instance_name)
            .field("trigger", &self.trigger)
            .field("api_url", &self.api_url)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("output", &self.output)
            .finish()
    }
}

impl RunIdentity {
    // A fresh run of `instance`.
    pub fn of(instance: &super::instances::ScriptInstance) -> Result<Self, RunnerError> {
        let mut entropy = [0_u8; 12];
        getrandom::fill(&mut entropy).map_err(|error| RunnerError::Io(io::Error::other(error)))?;
        Ok(Self {
            run_id: hex::encode(entropy),
            instance_id: instance.id.clone(),
            instance_name: instance.name.clone(),
            trigger: Some(instance.trigger),
            api_url: None,
            token: None,
            output: OutputInjector::default(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct ScriptExecutionRequest {
    pub manifest: ScriptManifest,
    // Package directory for a manifest package, or the scripts directory for a bare script.
    pub root: PathBuf,
    pub options: Vec<ResolvedOption>,
    pub context: JobExecutionContext,
    pub identity: RunIdentity,
    pub timeout: Option<Duration>,
    pub termination_grace: Duration,
    pub interpreters: InterpreterConfig,
    pub confinement: ConfinementPolicy,
    #[doc(hidden)]
    pub supervisor_executable: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ExecutionDisposition {
    Succeeded,
    // Exit 95: the script decided it had nothing to do.
    Skipped,
    Failed,
    Cancelled,
    TimedOut,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ScriptExecutionResult {
    pub disposition: ExecutionDisposition,
    pub exit_code: Option<i32>,
    // Captured stdout/stderr, already truncated to the tail budget and redacted.
    pub output: Vec<u8>,
    // Every byte the script wrote, including what `output` no longer holds.
    pub output_bytes: u64,
    pub output_truncated: bool,
    pub error_message: Option<String>,
    pub confinement: Confinement,
}

// Where the exchange with the process that supervises a script broke off.
#[derive(Debug, thiserror::Error)]
pub enum SupervisorFault {
    // The request did not write or read as JSON: what the JSON library said
    // of it, with no secret of the run left in it.
    #[error("{0}")]
    Request(String),
    #[error("supervisor request is too large")]
    RequestTooLarge,
    #[error("supervisor stdin was unavailable")]
    NoStdin,
    #[error("supervisor stdout was unavailable")]
    NoStdout,
    #[error("supervisor stderr was unavailable")]
    NoStderr,
    #[error("supervisor did not confirm script launch")]
    Unconfirmed,
    #[error("output collector remained shared")]
    OutputShared,
    #[error("output collector was poisoned")]
    OutputPoisoned,
    #[error("child stdout was unavailable")]
    NoChildStdout,
    #[error("child stderr was unavailable")]
    NoChildStderr,
    #[error("missing Go source")]
    NoGoSource,
    #[error("{0}")]
    OutputTask(tokio::task::JoinError),
}

#[derive(Debug, thiserror::Error)]
pub enum RunnerError {
    // The sandbox is required and could not be had, so nothing was started.
    #[error("the script was not run: a sandbox is required, and {0}")]
    ConfinementRequired(UnconfinedCause),
    #[error("script entrypoint is unavailable or unsafe")]
    InvalidEntrypoint,
    #[error("script environment value is invalid")]
    InvalidEnvironment,
    #[error("batch script argument contains a line break")]
    InvalidBatchArgument,
    #[error("script timeout is too large for this platform")]
    InvalidTimeout,
    #[error("post-processing supervisor protocol failed: {0}")]
    SupervisorProtocol(SupervisorFault),
    #[error("post-processing process failed: {0}")]
    Io(#[from] io::Error),
}

impl From<weaver_server_disk::store::DiskError> for RunnerError {
    fn from(error: weaver_server_disk::store::DiskError) -> Self {
        Self::Io(error.into())
    }
}

impl RunnerError {
    // What a run that ended with this error is recorded with.
    pub fn confinement(&self) -> Confinement {
        match self {
            Self::ConfinementRequired(cause) => Confinement::Unconfined(*cause),
            Self::InvalidEntrypoint
            | Self::InvalidEnvironment
            | Self::InvalidBatchArgument
            | Self::InvalidTimeout
            | Self::SupervisorProtocol(_)
            | Self::Io(_) => Confinement::NotRecorded,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct SupervisorRequest {
    program: PathBuf,
    args: Vec<OsStringWire>,
    env: BTreeMap<OsStringWire, OsStringWire>,
    cwd: PathBuf,
    // Whether `cwd` is a directory of the run's own. A confined run without
    // one works in its private temporary directory.
    has_directory: bool,
    // `args` is an already escaped cmd.exe command line.
    #[serde(default)]
    raw_args: bool,
    // The directory a Go script is built under before it is executed with the
    // script arguments. Set for a Go source only.
    #[serde(default)]
    go_build_root: Option<PathBuf>,
    // What the path rules are computed from. `temp_dir` is made by the
    // supervisor and removed by the process that started it.
    confinement: ConfinementInputs,
    confinement_mode: ConfinementMode,
}

// The path rules' inputs for one run of `program`.
fn confinement_inputs(
    policy: &ConfinementPolicy,
    facts: &CompatibilityFacts,
    script_root: PathBuf,
    program: &Path,
    job_dirs: Vec<PathBuf>,
    go_run: bool,
) -> Result<ConfinementInputs, RunnerError> {
    let search = std::env::var_os("PATH");
    // The confined directories are judged by absolute path.
    let data_dir = facts
        .data_dir
        .as_deref()
        .map(std::path::absolute)
        .transpose()?;
    let go_dirs = match data_dir.as_deref() {
        Some(data_dir) if go_run => vec![
            data_dir.join(GO_BUILD_CACHE_DIR),
            data_dir.join(GO_BUILD_OUTPUT_DIR),
        ],
        Some(_) | None => Vec::new(),
    };
    let confined = confinement::SUPPORTED
        && match policy.mode {
            ConfinementMode::Off => false,
            ConfinementMode::WhereSupported | ConfinementMode::Required => true,
        };
    let temp_dir = if confined {
        let mut unique = [0_u8; 12];
        getrandom::fill(&mut unique).map_err(|error| RunnerError::Io(io::Error::other(error)))?;
        Some(
            data_dir
                .clone()
                .unwrap_or_else(std::env::temp_dir)
                .join(confinement::SCRIPT_TEMP_DIR)
                .join(hex::encode(unique)),
        )
    } else {
        None
    };
    Ok(ConfinementInputs {
        script_root,
        program: confinement::locate_program(program, search.as_deref()),
        // A folder on a share has no path on this machine to grant.
        job_dirs: job_dirs
            .into_iter()
            .chain(facts.final_directory_override.clone())
            .filter_map(|directory| told(&directory).into_local().ok())
            .map(|directory| std::path::absolute(&directory).unwrap_or(directory))
            .collect(),
        download_roots: facts
            .complete_dir
            .iter()
            .chain(&facts.intermediate_dir)
            .chain(&policy.category_dirs)
            .cloned()
            .collect(),
        complete_dir: facts.complete_dir.clone(),
        intermediate_dir: facts.intermediate_dir.clone(),
        data_dir,
        config_dir: policy.config_dir.clone(),
        app_dir: facts.app_dir.clone().or_else(program_dir),
        go_dirs,
        temp_dir,
        scratch_dir: policy.scratch_dir.clone(),
        operator_paths: policy.paths.to_vec(),
        home: std::env::var_os("HOME").map(PathBuf::from),
    })
}

// The directory this server's own program is in.
fn program_dir() -> Option<PathBuf> {
    std::env::current_exe()
        .ok()
        .and_then(|path| path.parent().map(PathBuf::from))
}

// A run's private temporary directory, removed when the run is over. The
// confined supervisor may write in it but not remove it from its parent, and
// a run that is killed cannot clean up after itself.
struct PrivateTempDir(Option<PathBuf>);

impl PrivateTempDir {
    async fn close(mut self) {
        if let Some(directory) = self.0.take() {
            let _ =
                tokio::task::spawn_blocking(move || confinement::remove_temp_dir(&directory)).await;
        }
    }
}

// Reached only when the run was abandoned before it ended.
impl Drop for PrivateTempDir {
    fn drop(&mut self) {
        let Some(directory) = self.0.take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || confinement::remove_temp_dir(&directory));
            }
            Err(_) => confinement::remove_temp_dir(&directory),
        }
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
struct OsStringWire(String);

impl OsStringWire {
    fn from_os(value: impl Into<OsString>) -> Result<Self, RunnerError> {
        value
            .into()
            .into_string()
            .map(Self)
            .map_err(|_| RunnerError::InvalidEnvironment)
    }

    fn into_os(self) -> OsString {
        OsString::from(self.0)
    }
}

// Run one script to completion, honouring cancellation and the timeout.
pub async fn execute_script(
    request: ScriptExecutionRequest,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<ScriptExecutionResult, RunnerError> {
    execute_script_observed(request, cancellation, None).await
}

pub async fn execute_script_observed(
    request: ScriptExecutionRequest,
    cancellation: Option<watch::Receiver<bool>>,
    events: Option<mpsc::Sender<ScriptOutputEvent>>,
) -> Result<ScriptExecutionResult, RunnerError> {
    execute_script_tapped(request, cancellation, events, None).await
}

// The secrets in an option's value, for the run's output to be cleared of.
pub(super) fn option_secrets(value: &OptionValue) -> Vec<Vec<u8>> {
    match value {
        OptionValue::Secret(value) => value
            .redacted()
            .map(|part| part.as_bytes().to_vec())
            .collect(),
        OptionValue::String(_)
        | OptionValue::Integer(_)
        | OptionValue::Number(_)
        | OptionValue::Boolean(_) => Vec::new(),
    }
}

// [`execute_script_observed`], with each captured line also handed to `tap`
// as it arrives.
pub async fn execute_script_tapped(
    request: ScriptExecutionRequest,
    cancellation: Option<watch::Receiver<bool>>,
    events: Option<mpsc::Sender<ScriptOutputEvent>>,
    tap: Option<OutputTap>,
) -> Result<ScriptExecutionResult, RunnerError> {
    let mut secrets = request
        .options
        .iter()
        .flat_map(|option| option_secrets(option.value()))
        .collect::<Vec<_>>();
    if let Some(password) = request
        .context
        .compatibility
        .password
        .as_deref()
        .filter(|password| !password.is_empty())
    {
        secrets.push(password.as_bytes().to_vec());
    }
    if let Some(token) = request.identity.token.as_deref() {
        secrets.push(token.as_bytes().to_vec());
    }
    if let Some(source_url) = request.context.source_url.as_deref() {
        append_source_url_secrets(&mut secrets, source_url);
    }

    let adapter = request.manifest.adapter();
    let display_name = request.manifest.display_name().to_string();
    let grace = if request.termination_grace.is_zero() {
        DEFAULT_TERMINATION_GRACE
    } else {
        request.termination_grace
    };
    if request
        .timeout
        .is_some_and(|duration| Instant::now().checked_add(duration).is_none())
        || Instant::now().checked_add(grace).is_none()
    {
        return Err(RunnerError::InvalidTimeout);
    }

    // It reads the disk.
    let (request, prepared) = tokio::task::spawn_blocking(move || {
        let prepared = prepare_execution(&request);
        (request, prepared)
    })
    .await
    .map_err(io::Error::from)?;
    let mut prepared = prepared?;
    prepared.capture = CapturePolicy {
        secrets: Arc::new(secrets.clone()),
        event: Some(ScriptEventLabel::PostProcessing),
        events,
        tap,
    };
    tracing::info!(
        script = %display_name,
        adapter = adapter.as_str(),
        job_id = request.context.job_id,
        timeout_seconds = request.timeout.map(|duration| duration.as_secs()),
        "starting post-processing script"
    );
    let started = Instant::now();
    let mut result = execute_supervised(prepared, request.timeout, grace, cancellation).await;
    if let Ok(result) = result.as_mut() {
        // Every line was redacted as it was captured; this pass only catches a
        // secret written across lines, and must not grow the output past the
        // ring.
        let redacted = redact_bytes(&result.output, &secrets);
        if redacted != result.output {
            let mut ring = BoundedOutput::default();
            ring.push(redacted);
            result.output_truncated |= ring.truncated;
            result.output = ring.into_bytes();
        }
        if let Some(message) = &mut result.error_message {
            *message = redact_string(message, &secrets);
        }
    }
    match &result {
        Ok(result) => tracing::info!(
            script = %display_name,
            result = ?result.disposition,
            exit_code = result.exit_code,
            duration_ms = started.elapsed().as_millis() as u64,
            output_truncated = result.output_truncated,
            "post-processing script finished"
        ),
        Err(error) => tracing::info!(
            script = %display_name,
            error = %error,
            duration_ms = started.elapsed().as_millis() as u64,
            "post-processing script could not run"
        ),
    }
    result.map_err(|error| redact_runner_error(error, &secrets))
}

// An invocation without job lifecycle authority. All kinds share this runner.
pub struct ExecutionSpec {
    pub manifest: ScriptManifest,
    pub root: PathBuf,
    pub options: Vec<ResolvedOption>,
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub argv: Vec<OsString>,
    pub timeout: Option<Duration>,
    pub termination_grace: Duration,
    pub kind: ScriptEventLabel,
    pub run_id: String,
    pub identity: RunIdentity,
    pub facts: CompatibilityFacts,
    pub interpreters: InterpreterConfig,
    pub confinement: ConfinementPolicy,
    pub supervisor_executable: Option<PathBuf>,
}

pub async fn execute_spec(
    spec: ExecutionSpec,
    cancellation: Option<watch::Receiver<bool>>,
    events: Option<mpsc::Sender<ScriptOutputEvent>>,
) -> Result<ScriptExecutionResult, RunnerError> {
    execute_spec_tapped(spec, cancellation, events, None).await
}

// [`execute_spec`], with each captured line also handed to `tap` as it
// arrives.
pub async fn execute_spec_tapped(
    spec: ExecutionSpec,
    cancellation: Option<watch::Receiver<bool>>,
    events: Option<mpsc::Sender<ScriptOutputEvent>>,
    tap: Option<OutputTap>,
) -> Result<ScriptExecutionResult, RunnerError> {
    let root = canonical(&spec.root)?;
    let entrypoint = canonical(&root.join(spec.manifest.entrypoint()))?;
    if !entrypoint.starts_with(&root) || !is_file(&entrypoint) {
        return Err(RunnerError::InvalidEntrypoint);
    }
    let (program, mut args) = resolve_program(&entrypoint, &spec.interpreters)?;
    let raw_args = append_script_arguments(&entrypoint, &mut args, spec.argv)?;
    let go_run = is_go_source(&entrypoint);
    let mut env = sanitized_platform_environment()?;
    if go_run {
        insert_go_environment(&mut env, &spec.facts, spec.interpreters.go_root.as_deref())?;
    }
    insert_nzbget_global_options(&mut env, &spec.facts, &spec.identity)?;
    insert_compat_options(&mut env, "NZBPO", &spec.options)?;
    insert_options(&mut env, "SAB_OPTION_", &spec.options)?;
    insert_weaver_env(&mut env, &spec.identity, &spec.facts, &spec.options)?;
    insert_parameters(&mut env, &spec.facts.parameters, &spec.manifest)?;
    let source_url = spec
        .env
        .get("NZBNA_URL")
        .or_else(|| spec.env.get("NZBNP_URL"))
        .cloned();
    for (name, value) in spec.env {
        insert_env(&mut env, &name, &value)?;
    }
    let mut secrets = spec
        .options
        .iter()
        .flat_map(|option| option_secrets(option.value()))
        .collect::<Vec<_>>();
    if let Some(password) = spec
        .facts
        .password
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        secrets.push(password.as_bytes().to_vec());
    }
    if let Some(token) = spec.identity.token {
        secrets.push(token.into_bytes());
    }
    if let Some(source_url) = source_url.as_deref() {
        append_source_url_secrets(&mut secrets, source_url);
    }
    let confinement_mode = spec.confinement.mode;
    let (cwd, confinement) = {
        let (facts, program) = (spec.facts.clone(), program.clone());
        tokio::task::spawn_blocking(move || {
            let cwd = run_folder(&spec.cwd, &root, &facts)?;
            let inputs = confinement_inputs(
                &spec.confinement,
                &facts,
                root,
                &program,
                vec![spec.cwd],
                go_run,
            )?;
            Ok::<_, RunnerError>((cwd, inputs))
        })
        .await
        .map_err(io::Error::from)??
    };
    let go_build_root = go_run
        .then(|| go_build_root(&spec.facts, &confinement))
        .transpose()?;
    let prepared = PreparedExecution {
        injector: spec.identity.output,
        supervisor_executable: spec.supervisor_executable,
        supervisor: SupervisorRequest {
            program,
            args: args
                .into_iter()
                .map(OsStringWire::from_os)
                .collect::<Result<_, _>>()?,
            env,
            cwd,
            has_directory: spec.kind.has_directory(),
            raw_args,
            go_build_root,
            confinement,
            confinement_mode,
        },
        capture: CapturePolicy {
            secrets: Arc::new(secrets.clone()),
            event: Some(spec.kind.clone()),
            events,
            tap,
        },
    };
    tracing::info!(run_id = %spec.run_id, event = %spec.kind, "starting script");
    let mut result = execute_supervised(
        prepared,
        spec.timeout,
        spec.termination_grace.max(Duration::from_millis(1)),
        cancellation,
    )
    .await
    .map_err(|error| redact_runner_error(error, &secrets))?;
    if let Some(message) = &mut result.error_message {
        *message = redact_string(message, &secrets);
    }
    Ok(result)
}

// Receives each line of a run's captured output as it arrives: redacted, and
// with the commands the script issued already taken out.
pub type OutputTap = Arc<dyn Fn(&[u8]) + Send + Sync>;

#[derive(Clone, Default)]
struct CapturePolicy {
    secrets: Arc<Vec<Vec<u8>>>,
    event: Option<ScriptEventLabel>,
    events: Option<mpsc::Sender<ScriptOutputEvent>>,
    tap: Option<OutputTap>,
}

struct PreparedExecution {
    supervisor_executable: Option<PathBuf>,
    supervisor: SupervisorRequest,
    capture: CapturePolicy,
    injector: OutputInjector,
}

// Adds lines to a run's captured output that the script did not print: what
// it logged through the API. It reaches the output only while the script is
// running; a line offered at any other time is dropped.
#[derive(Clone, Default)]
pub struct OutputInjector(Arc<Mutex<Option<InjectionTarget>>>);

struct InjectionTarget {
    output: Arc<Mutex<BoundedOutput>>,
    secrets: Arc<Vec<Vec<u8>>>,
    tap: Option<OutputTap>,
}

impl std::fmt::Debug for OutputInjector {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("OutputInjector")
    }
}

impl OutputInjector {
    fn target(&self) -> std::sync::MutexGuard<'_, Option<InjectionTarget>> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn bind(&self, output: &Arc<Mutex<BoundedOutput>>, policy: &CapturePolicy) -> BoundInjector {
        *self.target() = Some(InjectionTarget {
            output: output.clone(),
            secrets: policy.secrets.clone(),
            tap: policy.tap.clone(),
        });
        BoundInjector(self.clone())
    }

    // `text` with the run's secrets taken out, or `None` when the script is
    // not running and nothing is known about what must be kept out.
    pub fn redact(&self, text: &str) -> Option<String> {
        let target = self.target();
        let target = target.as_ref()?;
        Some(redact_string(text, &target.secrets))
    }

    // Add `text` to the output as lines of its own. False when the script is
    // not running.
    pub fn push(&self, text: &str) -> bool {
        let target = self.target();
        let Some(target) = target.as_ref() else {
            return false;
        };
        let mut line = redact_string(text, &target.secrets).into_bytes();
        line.push(b'\n');
        if let Some(tap) = &target.tap {
            tap(&line);
        }
        let mut output = target
            .output
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        output.written = output.written.saturating_add(line.len() as u64);
        output.push(line);
        true
    }
}

// Lets go of the output when the capture that owns it is over.
struct BoundInjector(OutputInjector);

impl Drop for BoundInjector {
    fn drop(&mut self) {
        *self.0.target() = None;
    }
}

fn is_file(path: &Path) -> bool {
    Disk::local()
        .stat_blocking(&Location::local(path))
        .is_ok_and(|stat| stat.is_plain_file())
}

// The folder a script is started in: `folder`, the one it is told of. No
// process starts in a folder on a share, so a script told of one starts in
// weaver's data folder, else in its own `root`.
fn run_folder(
    folder: &Path,
    root: &Path,
    facts: &CompatibilityFacts,
) -> Result<PathBuf, RunnerError> {
    let here = match facts.directory_kind {
        DirectoryKind::Local => folder.to_path_buf(),
        DirectoryKind::Share => [Some(folder), facts.data_dir.as_deref()]
            .into_iter()
            .flatten()
            .find_map(|folder| told(folder).into_local().ok())
            .unwrap_or_else(|| root.to_path_buf()),
    };
    Ok(canonical(&here)?)
}

fn prepare_execution(request: &ScriptExecutionRequest) -> Result<PreparedExecution, RunnerError> {
    let root = canonical(&request.root)?;
    let entrypoint = canonical(&root.join(request.manifest.entrypoint()))?;
    if !entrypoint.starts_with(&root) || !is_file(&entrypoint) {
        return Err(RunnerError::InvalidEntrypoint);
    }

    let (program, mut args) = resolve_program(&entrypoint, &request.interpreters)?;
    let go_run = is_go_source(&entrypoint);
    let mut env = sanitized_platform_environment()?;
    if go_run {
        insert_go_environment(
            &mut env,
            &request.context.compatibility,
            request.interpreters.go_root.as_deref(),
        )?;
    }
    let adapter_args = adapter_environment_and_args(request, &mut env)?;
    let raw_args = append_script_arguments(&entrypoint, &mut args, adapter_args)?;

    let cwd = run_folder(
        &request.context.final_directory,
        &root,
        &request.context.compatibility,
    )?;
    let confinement = confinement_inputs(
        &request.confinement,
        &request.context.compatibility,
        root,
        &program,
        vec![
            request.context.working_directory.clone(),
            request.context.final_directory.clone(),
        ],
        go_run,
    )?;
    let go_build_root = go_run
        .then(|| go_build_root(&request.context.compatibility, &confinement))
        .transpose()?;

    Ok(PreparedExecution {
        injector: request.identity.output.clone(),
        supervisor_executable: request.supervisor_executable.clone(),
        supervisor: SupervisorRequest {
            program,
            args: args
                .into_iter()
                .map(OsStringWire::from_os)
                .collect::<Result<_, _>>()?,
            env,
            cwd,
            has_directory: true,
            raw_args,
            go_build_root,
            confinement,
            confinement_mode: request.confinement.mode,
        },
        capture: CapturePolicy::default(),
    })
}

fn script_extension(entrypoint: &Path) -> String {
    entrypoint
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase()
}

fn is_go_source(entrypoint: &Path) -> bool {
    script_extension(entrypoint) == "go"
}

fn is_batch_script(entrypoint: &Path) -> bool {
    matches!(script_extension(entrypoint).as_str(), "bat" | "cmd")
}

// Adds the script's positional arguments. Returns true when `args` is a
// finished cmd.exe command line that the supervisor must pass verbatim.
//
// std only escapes for cmd.exe when the program it spawns is the batch file
// itself; here the program is the configured interpreter, so std's ordinary
// quoting would reach cmd.exe unescaped. The batch tail is built with the
// same rules std uses for batch files instead.
fn append_script_arguments(
    entrypoint: &Path,
    args: &mut Vec<OsString>,
    values: Vec<OsString>,
) -> Result<bool, RunnerError> {
    if !is_batch_script(entrypoint) {
        args.extend(values);
        return Ok(false);
    }
    let script = entrypoint.to_str().ok_or(RunnerError::InvalidEntrypoint)?;
    // `/S /C "…"`: cmd.exe strips the outer quotes and runs what they held.
    let mut tail = format!("\"\"{script}\"");
    for value in values {
        let value = value
            .into_string()
            .map_err(|_| RunnerError::InvalidBatchArgument)?;
        tail.push(' ');
        append_batch_argument(&mut tail, &value)?;
    }
    tail.push('"');
    *args = vec![
        OsString::from("/D"),
        OsString::from("/V:OFF"),
        OsString::from("/S"),
        OsString::from("/C"),
        OsString::from(tail),
    ];
    Ok(true)
}

// Quotes one argument for a batch file's command line, after std's
// `append_bat_arg`: anything but a known-safe character forces quotes, `"`
// is doubled, `%` is defused with an empty `%cd:~,%` substring so no
// variable can expand, and backslashes before a quote are doubled. A line
// break would end the command, so it is refused.
fn append_batch_argument(line: &mut String, value: &str) -> Result<(), RunnerError> {
    if value.contains(['\r', '\n', '\0']) {
        return Err(RunnerError::InvalidBatchArgument);
    }
    const UNQUOTED: &str = r"#$*+-./:?@\_";
    let quote = value.is_empty()
        || value.ends_with('\\')
        || value.chars().any(|c| {
            (c.is_ascii() && !(c.is_ascii_alphanumeric() || UNQUOTED.contains(c))) || c.is_control()
        });
    if quote {
        line.push('"');
    }
    let mut backslashes = 0_usize;
    for c in value.chars() {
        if c == '\\' {
            backslashes += 1;
        } else {
            if c == '"' {
                line.extend(std::iter::repeat_n('\\', backslashes));
                line.push('"');
            } else if c == '%' {
                line.push_str("%%cd:~,");
            }
            backslashes = 0;
        }
        line.push(c);
    }
    if quote {
        line.extend(std::iter::repeat_n('\\', backslashes));
        line.push('"');
    }
    Ok(())
}

fn resolve_program(
    entrypoint: &Path,
    interpreters: &InterpreterConfig,
) -> Result<(PathBuf, Vec<OsString>), RunnerError> {
    match script_extension(entrypoint).as_str() {
        "py" => Ok((
            interpreters
                .python
                .clone()
                .unwrap_or_else(|| PathBuf::from("python3")),
            vec![entrypoint.as_os_str().to_owned()],
        )),
        "ps1" => Ok((
            interpreters
                .powershell
                .clone()
                .unwrap_or_else(|| PathBuf::from("pwsh")),
            vec![
                OsString::from("-NoProfile"),
                OsString::from("-NonInteractive"),
                OsString::from("-File"),
                entrypoint.as_os_str().to_owned(),
            ],
        )),
        "bat" | "cmd" => {
            if entrypoint
                .to_string_lossy()
                .contains(['"', '%', '^', '&', '|', '<', '>', '\r', '\n'])
            {
                return Err(RunnerError::InvalidEntrypoint);
            }
            let interpreter = interpreters
                .batch
                .clone()
                .or_else(|| std::env::var_os("COMSPEC").map(PathBuf::from))
                .unwrap_or_else(|| PathBuf::from("cmd.exe"));
            Ok((
                interpreter,
                vec![
                    OsString::from("/D"),
                    OsString::from("/S"),
                    OsString::from("/C"),
                    entrypoint.as_os_str().to_owned(),
                ],
            ))
        }
        // The supervisor builds this source separately before passing arguments
        // to the executable. The prefix identifies the source in its request.
        "go" => Ok((
            interpreters
                .go
                .clone()
                .unwrap_or_else(|| PathBuf::from("go")),
            vec![OsString::from("run"), entrypoint.as_os_str().to_owned()],
        )),
        _ => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let stat = Disk::local().stat_blocking(&Location::local(entrypoint))?;
                if stat
                    .permissions
                    .is_some_and(|permissions| permissions.mode() & 0o111 == 0)
                    && let Some((interpreter, interpreter_args)) = parse_shebang(entrypoint)?
                {
                    let mut args = interpreter_args;
                    args.push(entrypoint.as_os_str().to_owned());
                    return Ok((interpreter, args));
                }
            }
            Ok((entrypoint.to_path_buf(), vec![]))
        }
    }
}

#[cfg(unix)]
fn parse_shebang(entrypoint: &Path) -> Result<Option<(PathBuf, Vec<OsString>)>, RunnerError> {
    let mut bytes = [0_u8; 4096];
    let count = Disk::local()
        .open_blocking(&Location::local(entrypoint), OpenMode::Read)
        .and_then(|file| file.read_at(0, &mut bytes))?;
    let first = String::from_utf8_lossy(&bytes[..count]);
    let Some(line) = first
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("#!"))
    else {
        return Ok(None);
    };
    let mut words = line.split_ascii_whitespace();
    let Some(program) = words.next() else {
        return Ok(None);
    };
    Ok(Some((
        PathBuf::from(program),
        words.map(OsString::from).collect(),
    )))
}

fn adapter_environment_and_args(
    request: &ScriptExecutionRequest,
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
) -> Result<Vec<OsString>, RunnerError> {
    let context = &request.context;
    // Every script is handed every family of variables, so one written for
    // either client runs as it is and a new one can use weaver's own.
    let sab_status = sab_pipeline_status(&context.pipeline_outcome).to_string();
    let script_name = request
        .manifest
        .compatibility_name()
        .map(|name| name.as_str())
        .unwrap_or_else(|| request.manifest.entrypoint());
    for (name, value) in [
        ("SAB_VERSION", env!("CARGO_PKG_VERSION").to_string()),
        ("SAB_NZO_ID", context.job_id.to_string()),
        ("SAB_FINAL_NAME", context.name.clone()),
        ("SAB_FILENAME", context.nzb_filename.clone()),
        ("SAB_CAT", context.category.clone().unwrap_or_default()),
        ("SAB_GROUP", context.group.clone().unwrap_or_default()),
        (
            "SAB_COMPLETE_DIR",
            path_text(&context.final_directory)?.to_string(),
        ),
        ("SAB_STATUS", "Running".to_string()),
        ("SAB_PP_STATUS", sab_status.clone()),
        (
            "SAB_FAIL_MSG",
            context
                .compatibility
                .failure_message
                .clone()
                .unwrap_or_default(),
        ),
        ("SAB_URL", context.source_url.clone().unwrap_or_default()),
        ("SAB_FAILURE_URL", String::new()),
        ("SAB_BYTES", context.compatibility.total_bytes.to_string()),
        (
            "SAB_BYTES_DOWNLOADED",
            context.compatibility.downloaded_bytes.to_string(),
        ),
        (
            "SAB_BYTES_TRIED",
            context.compatibility.downloaded_bytes.to_string(),
        ),
        (
            "SAB_PASSWORD",
            context.compatibility.password.clone().unwrap_or_default(),
        ),
        ("SAB_REPAIR", i32::from(context.par_status != 0).to_string()),
        (
            "SAB_UNPACK",
            i32::from(context.unpack_status != 0).to_string(),
        ),
        ("SAB_SCRIPT", script_name.to_string()),
    ] {
        insert_env(env, name, &value)?;
    }
    for unavailable in [
        "SAB_CORRECT_PASSWORD",
        "SAB_DUPLICATE",
        "SAB_DUPLICATE_KEY",
        "SAB_ENCRYPTED",
        "SAB_OVERSIZED",
        "SAB_PP",
        "SAB_PRIORITY",
        "SAB_UNWANTED_EXT",
    ] {
        insert_env(env, unavailable, "")?;
    }
    if let Some(app_dir) = context.compatibility.app_dir.as_deref() {
        insert_env(env, "SAB_PROGRAM_DIR", path_text(app_dir)?)?;
    }
    insert_options(env, "SAB_OPTION_", &request.options)?;
    let arguments = vec![
        context.final_directory.as_os_str().to_owned(),
        OsString::from(&context.nzb_filename),
        OsString::from(&context.name),
        OsString::new(),
        OsString::from(context.category.as_deref().unwrap_or_default()),
        OsString::from(context.group.as_deref().unwrap_or_default()),
        OsString::from(sab_status),
        OsString::new(),
    ];

    let status = nzbget_pipeline_status(context);
    let total_status = status.split_once('/').map_or(status, |(total, _)| total);
    insert_env(env, "NZBPP_NZBID", &context.job_id.to_string())?;
    insert_env(env, "NZBPP_NZBNAME", &context.name)?;
    insert_env(env, "NZBPP_DIRECTORY", path_text(&context.final_directory)?)?;
    insert_env(env, "NZBPP_NZBFILENAME", &context.nzb_filename)?;
    insert_env(env, "NZBPP_QUEUEDFILE", &context.nzb_filename)?;
    insert_env(
        env,
        "NZBPP_URL",
        context.source_url.as_deref().unwrap_or_default(),
    )?;
    insert_env(
        env,
        "NZBPP_FINALDIR",
        path_text(
            context
                .compatibility
                .final_directory_override
                .as_deref()
                .unwrap_or(&context.final_directory),
        )?,
    )?;
    insert_env(
        env,
        "NZBPP_CATEGORY",
        context.category.as_deref().unwrap_or_default(),
    )?;
    // The job's tags, comma separated: a tag never holds a comma.
    insert_env(env, "NZBPP_TAGS", &context.compatibility.tags.join(","))?;
    insert_env(env, "NZBPP_STATUS", status)?;
    insert_env(env, "NZBPP_TOTALSTATUS", total_status)?;
    insert_env(
        env,
        "NZBPP_SCRIPTSTATUS",
        context.compatibility.previous_script_status.as_str(),
    )?;
    insert_env(env, "NZBPP_PARSTATUS", &context.par_status.to_string())?;
    insert_env(
        env,
        "NZBPP_UNPACKSTATUS",
        &context.unpack_status.to_string(),
    )?;
    insert_env(
        env,
        "NZBPP_HEALTH",
        &context.compatibility.health_milli.to_string(),
    )?;
    insert_env(
        env,
        "NZBPP_CRITICALHEALTH",
        &context.compatibility.critical_health_milli.to_string(),
    )?;
    insert_compat_options(env, "NZBPO", &request.options)?;
    insert_nzbget_global_options(env, &context.compatibility, &request.identity)?;
    insert_parameters(env, &context.compatibility.parameters, &request.manifest)?;
    let final_directory = context
        .compatibility
        .final_directory_override
        .as_deref()
        .unwrap_or(&context.final_directory);
    for (name, value) in [
        ("WEAVER_JOB_ID", context.job_id.to_string()),
        ("WEAVER_JOB_NAME", context.name.clone()),
        (
            "WEAVER_CATEGORY",
            context.category.clone().unwrap_or_default(),
        ),
        (
            "WEAVER_DIRECTORY",
            path_text(&context.final_directory)?.to_string(),
        ),
        (
            "WEAVER_FINAL_DIRECTORY",
            path_text(final_directory)?.to_string(),
        ),
        ("WEAVER_STATUS", total_status.to_string()),
    ] {
        insert_env(env, name, &value)?;
    }
    insert_weaver_env(
        env,
        &request.identity,
        &context.compatibility,
        &request.options,
    )?;
    Ok(arguments)
}

// What weaver tells every run about itself: which run and instance this is,
// where weaver keeps its files, and the instance's inputs.
fn insert_weaver_env(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    identity: &RunIdentity,
    facts: &CompatibilityFacts,
    options: &[ResolvedOption],
) -> Result<(), RunnerError> {
    let trigger = identity
        .trigger
        .map_or_else(String::new, |trigger| trigger.to_string());
    for (name, value) in [
        ("WEAVER_RUN_ID", Some(identity.run_id.as_str())),
        ("WEAVER_INSTANCE_ID", Some(identity.instance_id.as_str())),
        (
            "WEAVER_INSTANCE_NAME",
            Some(identity.instance_name.as_str()),
        ),
        ("WEAVER_TRIGGER", Some(trigger.as_str())),
        ("WEAVER_API_URL", identity.api_url.as_deref()),
        ("WEAVER_RUN_TOKEN", identity.token.as_deref()),
    ] {
        if let Some(value) = value {
            insert_env(env, name, value)?;
        }
    }
    insert_env(env, "WEAVER_VERSION", env!("CARGO_PKG_VERSION"))?;
    insert_env(env, vars::DIRECTORY_KIND, facts.directory_kind.as_str())?;
    for (name, directory) in [
        ("WEAVER_DATA_DIR", facts.data_dir.as_deref()),
        ("WEAVER_COMPLETE_DIR", facts.complete_dir.as_deref()),
    ] {
        if let Some(directory) = directory {
            insert_env(env, name, path_text(directory)?)?;
        }
    }
    insert_options(env, "WEAVER_INPUT_", options)
}

fn sab_pipeline_status(outcome: &PipelineOutcome) -> i32 {
    match outcome {
        PipelineOutcome::Succeeded => 0,
        PipelineOutcome::Failed { stage, .. } => match stage {
            super::model::PipelineFailureStage::Verify
            | super::model::PipelineFailureStage::Repair => 1,
            super::model::PipelineFailureStage::Extract
            | super::model::PipelineFailureStage::Move => 2,
            super::model::PipelineFailureStage::Download => -1,
        },
    }
}

fn nzbget_pipeline_status(context: &JobExecutionContext) -> &'static str {
    if context.compatibility.marked_bad {
        return "FAILURE/BAD";
    }
    match &context.pipeline_outcome {
        PipelineOutcome::Succeeded if context.par_status == 2 || context.unpack_status == 2 => {
            "SUCCESS/ALL"
        }
        PipelineOutcome::Succeeded => "SUCCESS/HEALTH",
        PipelineOutcome::Failed { stage, .. } => match stage {
            super::model::PipelineFailureStage::Download => "FAILURE/HEALTH",
            super::model::PipelineFailureStage::Verify
            | super::model::PipelineFailureStage::Repair => "FAILURE/PAR",
            super::model::PipelineFailureStage::Extract => "FAILURE/UNPACK",
            super::model::PipelineFailureStage::Move => "FAILURE/MOVE",
        },
    }
}

fn insert_parameters(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    parameters: &[(String, String)],
    manifest: &ScriptManifest,
) -> Result<(), RunnerError> {
    let script = manifest
        .compatibility_name()
        .map(|name| name.as_str())
        .unwrap_or(manifest.entrypoint());
    for (name, value) in parameters {
        if !valid_parameter_name(name) || value.contains('\0') {
            continue;
        }
        insert_special_env(env, "NZBPR", name, value)?;
        if let Some((prefix, option)) = name.split_once(':')
            && prefix.eq_ignore_ascii_case(script)
            && !option.is_empty()
        {
            insert_special_env(env, "NZBPR", option, value)?;
        }
    }
    Ok(())
}

// The version the NZBGet facade reports, so a script that compares it
// against a minimum sees the same answer its `version` call would.
pub const NZBGET_COMPAT_VERSION: &str = "16.0-weaver";

// The user name a script is told to call the facade back with. The facade
// ignores the name; the password is the run's token.
const NZBGET_CONTROL_USERNAME: &str = "weaver";

fn insert_nzbget_global_options(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    facts: &CompatibilityFacts,
    identity: &RunIdentity,
) -> Result<(), RunnerError> {
    insert_special_env(env, "NZBOP", "Version", NZBGET_COMPAT_VERSION)?;
    // A script that calls weaver back through the facade builds its address
    // from these. They are set only for a run that holds a token, and the
    // token stops working when the run ends.
    if let (Some(url), Some(token)) = (identity.api_url.as_deref(), identity.token.as_deref())
        && let Some((host, port)) = control_endpoint(url)
    {
        for (name, value) in [
            ("ControlIP", host.as_str()),
            ("ControlPort", port.as_str()),
            ("ControlUsername", NZBGET_CONTROL_USERNAME),
            ("ControlPassword", token),
        ] {
            insert_special_env(env, "NZBOP", name, value)?;
        }
    }
    for (name, value) in [
        ("AppDir", facts.app_dir.as_deref()),
        ("MainDir", facts.data_dir.as_deref()),
        ("InterDir", facts.intermediate_dir.as_deref()),
        ("DestDir", facts.complete_dir.as_deref()),
        ("TempDir", facts.temp_dir.as_deref()),
    ] {
        if let Some(value) = value {
            insert_special_env(env, "NZBOP", name, path_text(value)?)?;
        }
    }
    Ok(())
}

// The host and port of the address scripts reach this server at. An IPv6
// host keeps its brackets so that `http://{ip}:{port}/` stays a valid URL.
fn control_endpoint(api_url: &str) -> Option<(String, String)> {
    let url = url::Url::parse(api_url).ok()?;
    // The serialized host, which keeps an IPv6 address in brackets.
    let host = url.host_str()?.to_string();
    let port = url.port_or_known_default()?;
    Some((host, port.to_string()))
}

fn sanitized_platform_environment() -> Result<BTreeMap<OsStringWire, OsStringWire>, RunnerError> {
    const ALLOWED: &[&str] = &[
        "PATH",
        "HOME",
        "USERPROFILE",
        "SYSTEMROOT",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "TEMP",
        "TMP",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "TZ",
    ];
    let mut env = BTreeMap::new();
    for name in ALLOWED {
        if let Some(value) = std::env::var_os(name) {
            env.insert(OsStringWire::from_os(*name)?, OsStringWire::from_os(value)?);
        }
    }
    Ok(env)
}

// The Go build cache, kept under weaver's data directory.
const GO_BUILD_CACHE_DIR: &str = ".weaver-go-cache";
// Where a Go script's executable is built, beside the cache: the system
// temporary directory may be mounted noexec.
const GO_BUILD_OUTPUT_DIR: &str = ".weaver-go-build";

// Named here rather than by the supervisor, which is started without an
// environment to find a temporary directory in.
fn go_build_root(
    facts: &CompatibilityFacts,
    confinement: &ConfinementInputs,
) -> Result<PathBuf, RunnerError> {
    Ok(match (facts.data_dir.as_deref(), &confinement.temp_dir) {
        (Some(data_dir), _) => std::path::absolute(data_dir)?.join(GO_BUILD_OUTPUT_DIR),
        (None, Some(temp_dir)) => temp_dir.clone(),
        (None, None) => std::env::temp_dir(),
    })
}

// What `go run` needs beyond the platform environment. Go will not build
// without a build cache and looks for one under a home directory the daemon
// may not have, so the cache is weaver's own: nothing is written beside the
// scripts, and a read-only scripts directory still works. `GOPROXY=off` keeps
// a build off the network, which is why a Go script is a single file that
// imports the standard library only. A toolchain Weaver installed is told
// where it is and to stay itself: it neither uses nor fetches another.
fn insert_go_environment(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    facts: &CompatibilityFacts,
    go_root: Option<&Path>,
) -> Result<(), RunnerError> {
    if let Some(data_dir) = facts.data_dir.as_deref() {
        // Go refuses a relative cache path.
        let cache = std::path::absolute(data_dir)?.join(GO_BUILD_CACHE_DIR);
        insert_env(env, "GOCACHE", path_text(&cache)?)?;
    }
    if let Some(go_root) = go_root {
        let go_root = std::path::absolute(go_root)?;
        insert_env(env, "GOROOT", path_text(&go_root)?)?;
        insert_env(env, "GOTOOLCHAIN", "local")?;
    }
    insert_env(env, "GOPROXY", "off")
}

fn insert_env(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    name: &str,
    value: &str,
) -> Result<(), RunnerError> {
    if name.contains(['\0', '=']) || value.contains('\0') {
        return Err(RunnerError::InvalidEnvironment);
    }
    env.insert(OsStringWire::from_os(name)?, OsStringWire::from_os(value)?);
    Ok(())
}

fn insert_options(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    prefix: &str,
    options: &[ResolvedOption],
) -> Result<(), RunnerError> {
    for option in options {
        let name = format!("{prefix}{}", env_name(option.name().as_str()));
        insert_env(env, &name, &option_value_text(option.value()))?;
    }
    Ok(())
}

fn insert_special_env(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    prefix: &str,
    name: &str,
    value: &str,
) -> Result<(), RunnerError> {
    let original = format!("{prefix}_{name}");
    insert_env(env, &original, value)?;
    let normalized = env_name(&original);
    if normalized != original {
        insert_env(env, &normalized, value)?;
    }
    Ok(())
}

fn insert_compat_options(
    env: &mut BTreeMap<OsStringWire, OsStringWire>,
    prefix: &str,
    options: &[ResolvedOption],
) -> Result<(), RunnerError> {
    for option in options {
        insert_special_env(
            env,
            prefix,
            option.name().as_str(),
            &option_value_text(option.value()),
        )?;
    }
    Ok(())
}

pub fn option_value_text(value: &OptionValue) -> String {
    match value {
        OptionValue::String(value) => value.clone(),
        OptionValue::Integer(value) => value.to_string(),
        OptionValue::Number(value) => value.to_string(),
        OptionValue::Boolean(value) => if *value { "yes" } else { "no" }.to_string(),
        OptionValue::Secret(value) => value.expose_for_execution().to_string(),
    }
}

// A fetched URL can carry a credential in userinfo or a query parameter.
// Keep ordinary source URLs visible, but protect credential-bearing ones before
// their script output is parsed into logs, directives or retained output.
fn append_source_url_secrets(secrets: &mut Vec<Vec<u8>>, source_url: &str) {
    let Ok(url) = url::Url::parse(source_url) else {
        return;
    };
    if !weaver_server_base::UrlScheme::of(url.scheme()).is_http() {
        return;
    }
    let mut components = Vec::new();
    let mut sensitive = false;
    if !url.username().is_empty() {
        sensitive = true;
        if url.password().is_none() && url.username().len() >= 4 {
            components.push(url.username().as_bytes().to_vec());
        }
    }
    if let Some(password) = url.password().filter(|password| !password.is_empty()) {
        sensitive = true;
        if password.len() >= 4 {
            components.push(password.as_bytes().to_vec());
        }
    }
    if let Some(query) = url.query() {
        for pair in query.split('&') {
            if let Some((key, value)) = pair.split_once('=')
                && sensitive_url_query_key(key)
                && !value.is_empty()
            {
                sensitive = true;
                if value.len() >= 4 {
                    components.push(value.as_bytes().to_vec());
                }
            }
        }
        for (key, value) in url.query_pairs() {
            if sensitive_url_query_key(&key) && !value.is_empty() {
                sensitive = true;
                if value.len() >= 4 {
                    components.push(value.as_bytes().to_vec());
                }
            }
        }
    }
    if sensitive {
        secrets.push(source_url.as_bytes().to_vec());
        secrets.extend(components);
    }
}

fn sensitive_url_query_key(key: &str) -> bool {
    let key = key.replace(['_', '-'], "").to_ascii_lowercase();
    matches!(
        key.as_str(),
        "apikey"
            | "accesstoken"
            | "token"
            | "auth"
            | "authorization"
            | "password"
            | "passwd"
            | "secret"
            | "signature"
            | "sig"
            | "key"
            | "xamzsignature"
            | "xamzcredential"
            | "xamzsecuritytoken"
            | "xgoogsignature"
            | "xgoogcredential"
            | "xgoogsecuritytoken"
    )
}

fn redact_bytes(input: &[u8], secrets: &[Vec<u8>]) -> Vec<u8> {
    let patterns = redaction_patterns(secrets);
    let mut output = input.to_vec();
    for secret in patterns {
        let mut cursor = 0;
        while cursor + secret.len() <= output.len() {
            let Some(offset) = output[cursor..]
                .windows(secret.len())
                .position(|candidate| candidate == secret)
            else {
                break;
            };
            let start = cursor + offset;
            output.splice(start..start + secret.len(), REDACTED.iter().copied());
            cursor = start + REDACTED.len();
        }
    }
    output
}

// What redaction looks for, longest first.
fn redaction_patterns(secrets: &[Vec<u8>]) -> Vec<&[u8]> {
    // Capture emits complete lines independently. Multiline credentials must
    // therefore also redact each nonempty line before logs or directives leave
    // the capture task. Prefer longer matches when secret values overlap.
    let mut patterns: Vec<&[u8]> = secrets
        .iter()
        .flat_map(|secret| {
            std::iter::once(secret.as_slice()).chain(
                secret
                    .split(|byte| *byte == b'\n')
                    .map(|line| line.trim_suffix(b"\r")),
            )
        })
        .filter(|secret| !secret.is_empty())
        .collect();
    patterns.sort_unstable_by(|left, right| right.len().cmp(&left.len()).then(left.cmp(right)));
    patterns.dedup();
    patterns
}

fn redact_string(input: &str, secrets: &[Vec<u8>]) -> String {
    String::from_utf8_lossy_owned(redact_bytes(input.as_bytes(), secrets))
}

fn redact_runner_error(error: RunnerError, secrets: &[Vec<u8>]) -> RunnerError {
    if secrets.is_empty() {
        return error;
    }
    match error {
        RunnerError::SupervisorProtocol(SupervisorFault::Request(detail)) => {
            RunnerError::SupervisorProtocol(SupervisorFault::Request(redact_string(
                &detail, secrets,
            )))
        }
        RunnerError::Io(_) => {
            RunnerError::Io(io::Error::other("post-processing I/O operation failed"))
        }
        other @ (RunnerError::SupervisorProtocol(_)
        | RunnerError::ConfinementRequired(_)
        | RunnerError::InvalidEntrypoint
        | RunnerError::InvalidEnvironment
        | RunnerError::InvalidBatchArgument
        | RunnerError::InvalidTimeout) => other,
    }
}

fn env_name(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

fn path_text(path: &Path) -> Result<&str, RunnerError> {
    path.to_str().ok_or(RunnerError::InvalidEnvironment)
}

async fn execute_supervised(
    prepared: PreparedExecution,
    timeout: Option<Duration>,
    grace: Duration,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<ScriptExecutionResult, RunnerError> {
    let temp_dir = PrivateTempDir(prepared.supervisor.confinement.temp_dir.clone());
    let result = supervise(prepared, timeout, grace, cancellation).await;
    temp_dir.close().await;
    result
}

// The process a script is run under. It starts with no environment at all:
// one that inherited the server's would show it, secrets included, to a
// script reading `/proc`. What the script is told is in the request.
fn supervisor_command(executable: &Path) -> std::process::Command {
    let mut command = std::process::Command::new(executable);
    command.arg(SUPERVISOR_ARG).env_clear();
    command
}

async fn supervise(
    prepared: PreparedExecution,
    timeout: Option<Duration>,
    grace: Duration,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<ScriptExecutionResult, RunnerError> {
    let executable = prepared
        .supervisor_executable
        .clone()
        .map(Ok)
        .unwrap_or_else(std::env::current_exe)?;
    let mut command = Command::from(supervisor_command(&executable));
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.as_std_mut().process_group(0);
    }
    let spawn_started = Instant::now();
    let mut child = command.spawn()?;
    let supervisor_pid = child.id();
    weaver_server_base::runtime::perf_probe::record(
        "pp.runner.spawn_supervisor",
        spawn_started.elapsed(),
    );
    let request_json = weaver_json::to_vec(&prepared.supervisor).map_err(|error| {
        RunnerError::SupervisorProtocol(SupervisorFault::Request(error.to_string()))
    })?;
    let request_length = u64::try_from(request_json.len())
        .map_err(|_| RunnerError::SupervisorProtocol(SupervisorFault::RequestTooLarge))?;
    if request_length > MAX_SUPERVISOR_REQUEST_BYTES {
        return Err(RunnerError::SupervisorProtocol(
            SupervisorFault::RequestTooLarge,
        ));
    }
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| RunnerError::SupervisorProtocol(SupervisorFault::NoStdin))?;
    let output = Arc::new(Mutex::new(BoundedOutput::default()));
    // Bound before the script is launched, so that nothing it asks for can
    // arrive first, and let go of before the output is taken back below.
    let injected = prepared.injector.bind(&output, &prepared.capture);
    stdin.write_all(&request_length.to_le_bytes()).await?;
    stdin.write_all(&request_json).await?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| RunnerError::SupervisorProtocol(SupervisorFault::NoStdout))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| RunnerError::SupervisorProtocol(SupervisorFault::NoStderr))?;
    let stdout_task = tokio::spawn(capture_supervised_stdout(
        stdout,
        output.clone(),
        prepared.capture.clone(),
    ));
    let stderr_task = tokio::spawn(capture_stream(
        stderr,
        output.clone(),
        prepared.capture.clone(),
    ));

    let deadline = timeout
        .map(|timeout| {
            Instant::now()
                .checked_add(timeout)
                .ok_or(RunnerError::InvalidTimeout)
        })
        .transpose()?;
    let mut cancellation = cancellation;
    // Exit, cancellation and the timeout are all awaited together rather than
    // polled: waiting on the child reports the exit as soon as it happens, so a
    // script producing no output costs no wall clock beyond its own runtime.
    let (status, forced) = {
        let cancelled = async {
            match cancellation.as_mut() {
                Some(receiver) => loop {
                    if *receiver.borrow() {
                        return;
                    }
                    if receiver.changed().await.is_err() {
                        // Sender gone: nothing can cancel us any more.
                        std::future::pending::<()>().await;
                    }
                },
                // No cancellation channel: never fires.
                None => std::future::pending::<()>().await,
            }
        };
        let timed_out = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            biased;
            status = child.wait() => (Some(status?), None),
            () = cancelled => {
                terminate_supervisor(
                    &mut child,
                    supervisor_pid,
                    user_cancellation_grace(grace),
                )
                .await?;
                (None, Some(ExecutionDisposition::Cancelled))
            }
            () = timed_out => {
                terminate_supervisor(&mut child, supervisor_pid, grace).await?;
                (None, Some(ExecutionDisposition::TimedOut))
            }
        }
    };
    drop(stdin);
    let (stdout_result, stderr_result) = tokio::join!(stdout_task, stderr_task);
    let preamble = stdout_result
        .map_err(|error| RunnerError::SupervisorProtocol(SupervisorFault::OutputTask(error)))??;
    stderr_result
        .map_err(|error| RunnerError::SupervisorProtocol(SupervisorFault::OutputTask(error)))??;
    let confinement = match (preamble, forced) {
        (Some(Preamble::Launched(confinement)), _) => confinement,
        (Some(Preamble::Withheld(cause)), None) => {
            return Err(RunnerError::ConfinementRequired(cause));
        }
        (Some(Preamble::Withheld(cause)), Some(_)) => Confinement::Unconfined(cause),
        (None, Some(_)) => Confinement::NotRecorded,
        (None, None) => {
            return Err(RunnerError::SupervisorProtocol(
                SupervisorFault::Unconfirmed,
            ));
        }
    };
    drop(injected);
    let captured = Arc::try_unwrap(output)
        .map_err(|_| RunnerError::SupervisorProtocol(SupervisorFault::OutputShared))?
        .into_inner()
        .map_err(|_| RunnerError::SupervisorProtocol(SupervisorFault::OutputPoisoned))?;
    let exit_code = status.as_ref().and_then(ExitStatus::code);
    let disposition = forced.unwrap_or_else(|| exit_disposition(exit_code));
    if exit_code == Some(92) {
        // NZBGet's par-check request has no successor: repair is native and
        // already authoritative by the time scripts run.
        tracing::info!(
            "post-processing script requested a PAR check (exit 92); weaver's repair stage is authoritative"
        );
    }
    let output_truncated = captured.truncated;
    let output_bytes = captured.written;
    Ok(ScriptExecutionResult {
        disposition,
        exit_code,
        output: captured.into_bytes(),
        output_bytes,
        output_truncated,
        error_message: match disposition {
            ExecutionDisposition::TimedOut => Some("post-processing script timed out".into()),
            ExecutionDisposition::Cancelled => Some("post-processing script was cancelled".into()),
            ExecutionDisposition::Failed => Some(match exit_code {
                Some(code) => format!("post-processing script exited with status {code}"),
                None => "post-processing script terminated without an exit status".into(),
            }),
            ExecutionDisposition::Succeeded | ExecutionDisposition::Skipped => None,
        },
        confinement,
    })
}

// The newest [`MAX_SCRIPT_OUTPUT_BYTES`] of a run's output. Older bytes are
// dropped as newer ones arrive, mid-line if need be, so the ring never holds
// more than it hands over.
#[derive(Default)]
struct BoundedOutput {
    ring: VecDeque<u8>,
    // Every byte the script wrote, kept or not.
    written: u64,
    // Set exactly when a byte of output was dropped.
    truncated: bool,
    // Bytes the capture tasks hold as unfinished lines, which will displace
    // the oldest kept bytes once they arrive.
    pending: usize,
    // The most the ring and the unfinished lines held at once.
    #[cfg(test)]
    peak: usize,
}

impl BoundedOutput {
    const CAPACITY: usize = MAX_SCRIPT_OUTPUT_BYTES as usize;

    fn push(&mut self, bytes: Vec<u8>) {
        let mut bytes = bytes.as_slice();
        if bytes.len() > Self::CAPACITY {
            bytes = &bytes[bytes.len() - Self::CAPACITY..];
            self.truncated = true;
        }
        let over = (self.ring.len() + bytes.len()).saturating_sub(Self::CAPACITY);
        self.drop_oldest(over);
        self.ring.extend(bytes);
        self.observe();
    }

    fn drop_oldest(&mut self, count: usize) {
        let count = count.min(self.ring.len());
        if count > 0 {
            self.ring.drain(..count);
            self.truncated = true;
        }
    }

    // Record how much a capture task now holds as an unfinished line, and
    // make room for it: together they stay within the ring's capacity and
    // one read. Only a line longer than a read can drop kept bytes early.
    fn hold_pending(&mut self, before: usize, now: usize) {
        self.pending = self.pending.saturating_sub(before).saturating_add(now);
        let over =
            (self.ring.len() + self.pending).saturating_sub(Self::CAPACITY + READ_CHUNK_BYTES);
        self.drop_oldest(over);
        self.observe();
    }

    #[cfg(test)]
    fn observe(&mut self) {
        self.peak = self.peak.max(self.ring.len() + self.pending);
    }

    #[cfg(not(test))]
    fn observe(&mut self) {}

    // The kept bytes. When the oldest were dropped, a character the cut went
    // through is dropped whole rather than handed over in part.
    fn into_bytes(self) -> Vec<u8> {
        let mut bytes = Vec::from(self.ring);
        if self.truncated {
            let partial = bytes
                .iter()
                .take(3)
                .take_while(|byte| **byte & 0b1100_0000 == 0b1000_0000)
                .count();
            bytes.drain(..partial);
        }
        bytes
    }
}

async fn capture_supervised_stdout<R: AsyncRead + Unpin>(
    mut reader: R,
    output: Arc<Mutex<BoundedOutput>>,
    policy: CapturePolicy,
) -> Result<Option<Preamble>, io::Error> {
    let mut line = [0; Preamble::LEN];
    let preamble = match reader.read_exact(&mut line).await {
        Ok(_) => Preamble::decode(&line),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => None,
        Err(error) => return Err(error),
    };
    match preamble {
        Some(Preamble::Launched(_)) => {
            // Read only as far as it matches: output is handed on as it comes.
            let mut head = [0; Preamble::NOT_STARTED.len()];
            let mut read = 0;
            while read < head.len() && Preamble::NOT_STARTED.starts_with(&head[..read]) {
                match reader.read(&mut head[read..]).await? {
                    0 => break,
                    count => read += count,
                }
            }
            if head[..read] == *Preamble::NOT_STARTED {
                tokio::io::copy(&mut reader, &mut tokio::io::sink()).await?;
                return Ok(None);
            }
            let reader = AsyncReadExt::chain(&head[..read], reader);
            capture_stream(reader, output, policy).await?;
        }
        // Always drain the pipe, even when the script was never launched. The
        // supervisor's exit status must not masquerade as a script exit.
        Some(Preamble::Withheld(_)) | None => {
            tokio::io::copy(&mut reader, &mut tokio::io::sink()).await?;
        }
    }
    Ok(preamble)
}

async fn capture_stream<R: AsyncRead + Unpin>(
    mut reader: R,
    output: Arc<Mutex<BoundedOutput>>,
    policy: CapturePolicy,
) -> Result<(), io::Error> {
    // Nothing here holds more than one unfinished line, and a line is held
    // only up to the ring's capacity and one read: past that its oldest bytes
    // are dropped as newer ones arrive, before the line is complete.
    let mut pending = Vec::new();
    let mut held = 0;
    let mut oversized = false;
    let mut head_lost = false;
    let mut buffer = [0_u8; READ_CHUNK_BYTES];
    let hold = |held: &mut usize, now: usize| {
        if *held == now {
            return;
        }
        output
            .lock()
            .expect("output collector poisoned")
            .hold_pending(std::mem::replace(held, now), now);
    };
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            break;
        }
        {
            let mut output = output.lock().expect("output collector poisoned");
            output.written = output.written.saturating_add(count as u64);
        }
        for part in buffer[..count].split_inclusive(|byte| *byte == b'\n') {
            let overflow = (pending.len() + part.len()).saturating_sub(MAX_LOGICAL_LINE_BYTES);
            if overflow > 0 {
                // A part is never longer than a read, so it always fits.
                pending.drain(..overflow);
                oversized = true;
                head_lost = true;
            }
            pending.extend_from_slice(part);
            hold(&mut held, pending.len());
            if part.last() == Some(&b'\n') {
                let line = std::mem::take(&mut pending);
                hold(&mut held, 0);
                if std::mem::take(&mut oversized) {
                    capture_oversized_line(&line, std::mem::take(&mut head_lost), &output, &policy);
                } else {
                    capture_line(line, &output, &policy).await;
                }
            }
        }
    }
    hold(&mut held, 0);
    if oversized {
        capture_oversized_line(&pending, head_lost, &output, &policy);
    } else if !pending.is_empty() {
        capture_line(pending, &output, &policy).await;
    }
    Ok(())
}

// Keep the tail of a line too long to read for directives. Its head is gone,
// so it is never taken as a directive, only kept as output.
fn capture_oversized_line(
    line: &[u8],
    head_lost: bool,
    output: &Arc<Mutex<BoundedOutput>>,
    policy: &CapturePolicy,
) {
    let tail = redacted_tail(line, head_lost, BoundedOutput::CAPACITY, &policy.secrets);
    if let Some(tap) = &policy.tap {
        tap(&tail);
    }
    let mut output = output.lock().expect("output collector poisoned");
    output.truncated = true;
    output.push(tail);
}

// The last `keep` bytes of `line`, redacted. A secret the cut would go
// through is replaced whole, so no part of it is kept. When the line's head
// was already dropped (`head_lost`), a secret may have begun before what is
// held: if what is held begins with the end of a secret that reaches past the
// cut, that end is treated as the secret, at the cost of sometimes replacing
// a few bytes that only looked like one.
fn redacted_tail(line: &[u8], head_lost: bool, keep: usize, secrets: &[Vec<u8>]) -> Vec<u8> {
    let patterns = redaction_patterns(secrets);
    let mut cut = line.len().saturating_sub(keep);
    let mut straddled = false;
    loop {
        let begun_before = patterns.iter().filter(|_| head_lost).filter_map(|secret| {
            (1..secret.len())
                .map(|start| &secret[start..])
                .find(|rest| rest.len() > cut && line.starts_with(rest))
                .map(<[u8]>::len)
        });
        let reach = patterns
            .iter()
            .filter_map(|secret| {
                let first = cut.saturating_sub(secret.len() - 1);
                let last = (cut + secret.len() - 1).min(line.len());
                line.get(first..last)?
                    .windows(secret.len())
                    .rposition(|candidate| candidate == *secret)
                    .map(|offset| first + offset + secret.len())
                    .filter(|end| *end > cut)
            })
            .chain(begun_before)
            .max();
        match reach {
            Some(end) => {
                cut = end;
                straddled = true;
            }
            None => break,
        }
    }
    let mut tail = if straddled {
        REDACTED.to_vec()
    } else {
        Vec::new()
    };
    tail.extend(redact_bytes(&line[cut..], secrets));
    tail
}

async fn capture_line(line: Vec<u8>, output: &Arc<Mutex<BoundedOutput>>, policy: &CapturePolicy) {
    let newline = line.last() == Some(&b'\n');
    let redacted = redact_bytes(&line, &policy.secrets);
    let (tail, event) = if let Some(kind) = &policy.event {
        let (mut tail, event) = parse_line(kind, &String::from_utf8_lossy(&redacted));
        if !tail.is_empty() && newline {
            tail.push('\n');
        }
        (tail.into_bytes(), event)
    } else {
        (redacted, None)
    };
    if !tail.is_empty() {
        if let Some(tap) = &policy.tap {
            tap(&tail);
        }
        output.lock().expect("output collector poisoned").push(tail);
    }
    if let (Some(sender), Some(event)) = (&policy.events, event) {
        let _ = sender.send(event).await;
    }
}

// One reading of an exit status for every script and every trigger, so a
// script may use whichever convention it was written for: 0 and NZBGet's 92
// and 93 are success, 95 is "nothing to do", and anything else is a failure.
fn exit_disposition(exit_code: Option<i32>) -> ExecutionDisposition {
    match exit_code {
        Some(0 | 92 | 93) => ExecutionDisposition::Succeeded,
        Some(95) => ExecutionDisposition::Skipped,
        _ => ExecutionDisposition::Failed,
    }
}

async fn terminate_supervisor(
    child: &mut tokio::process::Child,
    pid: Option<u32>,
    grace: Duration,
) -> Result<(), RunnerError> {
    #[cfg(unix)]
    if let Some(pid) = pid {
        let pid = i32::try_from(pid).map_err(|_| RunnerError::InvalidEntrypoint)?;
        // SAFETY: a negative PID targets only the supervisor-created process group.
        unsafe {
            libc::kill(-pid, libc::SIGTERM);
        }
        let deadline = tokio::time::Instant::now()
            .checked_add(grace)
            .ok_or(RunnerError::InvalidTimeout)?;
        // Do not reap the leader during the grace period. It can exit on TERM
        // while a descendant ignores the signal. Keeping its PID reserved also
        // prevents the process-group identity from being reused before KILL.
        tokio::time::sleep_until(deadline).await;
        // SAFETY: the unreaped leader still reserves this process-group ID.
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
        let _ = child.wait().await?;
        return Ok(());
    }
    let _ = (pid, grace);
    child.kill().await?;
    let _ = child.wait().await?;
    Ok(())
}

// Hidden same-binary supervisor entrypoint. Call before normal CLI/config initialization.
pub fn maybe_run_supervisor_from_process_args() -> Option<i32> {
    (std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new(SUPERVISOR_ARG)))
        .then(run_supervisor_stdio)
}

pub fn run_supervisor_stdio() -> i32 {
    match run_supervisor_stdio_inner() {
        Ok(code) => code,
        Err(error) => {
            let _ = writeln!(io::stderr(), "post-processing supervisor failed: {error}");
            127
        }
    }
}

fn run_supervisor_stdio_inner() -> Result<i32, RunnerError> {
    #[cfg(windows)]
    let _job = WindowsJob::assign_current_process()?;
    let mut stdin = io::stdin();
    let request = read_supervisor_request(&mut stdin)?;
    let mut env: Vec<_> = request
        .env
        .into_iter()
        .map(|(key, value)| (key.into_os(), value.into_os()))
        .collect();
    let args: Vec<_> = request
        .args
        .into_iter()
        .map(OsStringWire::into_os)
        .collect();
    // The executable is built under the data directory, beside the Go cache.
    // Build and execute separately: a download name ending in .go must never
    // be interpreted by the compiler as another source file.
    let mut inputs = request.confinement;
    let temp_dir = inputs.temp_dir.clone();
    // A directory that is not there cannot be granted.
    if let Some(temp_dir) = &temp_dir {
        create_private_dir(temp_dir)?;
    }
    let build_dir = match &request.go_build_root {
        Some(root) => {
            Disk::local().create_dir_all_blocking(&Location::local(root))?;
            Some(tempfile::tempdir_in(root)?)
        }
        None => None,
    };
    if let Some(build_dir) = &build_dir {
        inputs.go_dirs.push(build_dir.path().to_path_buf());
    }
    if confinement::SUPPORTED {
        for directory in &inputs.go_dirs {
            Disk::local().create_dir_all_blocking(&Location::local(directory))?;
        }
    }
    let mut cwd = request.cwd;
    // Confined on the thread every process and thread from here on is
    // started from, so all of them are too.
    let confinement = match request.confinement_mode {
        ConfinementMode::Off => Confinement::Unconfined(UnconfinedCause::TurnedOff),
        ConfinementMode::WhereSupported | ConfinementMode::Required => {
            let rules =
                confinement::path_rules(&inputs, &confinement::on_disk, &confinement::in_place);
            let confinement = confinement::apply(&rules);
            if confinement == Confinement::Enforced
                && let Some(temp_dir) = &temp_dir
            {
                use_temp_dir(&mut env, temp_dir);
                if !request.has_directory || !rules.writes(&confinement::on_disk(&cwd)) {
                    cwd.clone_from(temp_dir);
                }
            }
            confinement
        }
    };
    match confinement {
        Confinement::Enforced => {}
        Confinement::Unconfined(cause) if request.confinement_mode == ConfinementMode::Required => {
            let mut output = io::stdout().lock();
            output.write_all(&Preamble::Withheld(cause).encode())?;
            output.flush()?;
            return Ok(125);
        }
        Confinement::Unconfined(_) | Confinement::NotRecorded => {
            if let Some(temp_dir) = &temp_dir {
                let _ = Disk::local().remove_dir_blocking(&Location::local(temp_dir));
            }
        }
    }
    let commands = supervisor_commands(
        &request.program,
        &args,
        &env,
        &cwd,
        request.raw_args,
        build_dir.as_ref().map(|dir| dir.path()),
    )?;
    let parent_pipe_lost = Arc::new(AtomicBool::new(false));
    let parent_liveness = parent_pipe_lost.clone();
    std::thread::spawn(move || {
        let mut byte = [0_u8; 1];
        loop {
            match stdin.read(&mut byte) {
                Ok(0) | Err(_) => {
                    parent_liveness.store(true, Ordering::Release);
                    break;
                }
                Ok(_) => {}
            }
        }
    });
    for (index, mut command) in commands.into_iter().enumerate() {
        if parent_pipe_lost.load(Ordering::Acquire) {
            return Ok(125);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // Said before anything runs: a script whose launch the parent was
        // never told of must not have run.
        if index == 0 {
            let mut output = io::stdout().lock();
            if output
                .write_all(&Preamble::Launched(confinement).encode())
                .and_then(|()| output.flush())
                .is_err()
            {
                return Ok(125);
            }
        }
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                if index == 0 {
                    let mut output = io::stdout().lock();
                    output.write_all(Preamble::NOT_STARTED)?;
                    output.flush()?;
                }
                return Err(error.into());
            }
        };
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| RunnerError::SupervisorProtocol(SupervisorFault::NoChildStdout))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| RunnerError::SupervisorProtocol(SupervisorFault::NoChildStderr))?;
        let stdout_thread = relay_thread(stdout, io::stdout(), parent_pipe_lost.clone());
        let stderr_thread = relay_thread(stderr, io::stderr(), parent_pipe_lost.clone());
        let status = loop {
            if parent_pipe_lost.load(Ordering::Acquire) {
                terminate_on_parent_pipe_loss(&mut child);
                return Ok(125);
            }
            if let Some(status) = child.try_wait()? {
                break status;
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        let _ = stdout_thread.join();
        let _ = stderr_thread.join();
        let code = status.code().unwrap_or(126);
        if code != 0 {
            return Ok(code);
        }
    }
    Ok(0)
}

// A directory of the run's own, for no other user. The one it is in is as
// private before anything is made there, so nobody else can reach the new one
// before its own permissions are set.
fn create_private_dir(directory: &Path) -> io::Result<()> {
    if let Some(parent) = directory.parent() {
        if let Some(above) = parent.parent() {
            Disk::local().create_dir_all_blocking(&Location::local(above))?;
        }
        make_private(&Location::local(parent))?;
    }
    make_private(&Location::local(directory))
}

// The directory at `at` made for this user alone. One that is there is left
// as it is.
fn make_private(at: &Location) -> io::Result<()> {
    match Disk::local().create_dir_blocking(at) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::Exists => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    #[cfg(unix)]
    {
        use std::fs::Permissions;
        use std::os::unix::fs::PermissionsExt;
        Disk::local().set_permissions_blocking(at, Permissions::from_mode(0o700))?;
    }
    Ok(())
}

// Point every name a program, or a script written for NZBGet, looks for its
// temporary directory under at `directory`.
fn use_temp_dir(env: &mut Vec<(OsString, OsString)>, directory: &Path) {
    const NAMES: [&str; 5] = ["TMPDIR", "TEMP", "TMP", "NZBOP_TempDir", "NZBOP_TEMPDIR"];
    env.retain(|(name, _)| !NAMES.iter().any(|temp| name == temp));
    env.extend(NAMES.map(|name| (OsString::from(name), directory.as_os_str().to_owned())));
}

// The commands the supervisor spawns in order, each with its environment and
// working directory. A script runs in `cwd`. A Go script is first built from
// `build_dir`, which holds nothing but the build's own output: Go reads module
// and workspace files from its working directory and its parents, and the
// files of a download must never steer the build of the script.
fn supervisor_commands(
    program: &Path,
    args: &[OsString],
    env: &[(OsString, OsString)],
    cwd: &Path,
    raw_args: bool,
    build_dir: Option<&Path>,
) -> Result<Vec<std::process::Command>, RunnerError> {
    let command = |program: &Path, dir: &Path| {
        let mut command = std::process::Command::new(program);
        command
            .env_clear()
            .envs(env.iter().cloned())
            .current_dir(dir);
        command
    };
    let mut commands = Vec::new();
    if let Some(build_dir) = build_dir {
        let source = args
            .get(1)
            .ok_or_else(|| RunnerError::SupervisorProtocol(SupervisorFault::NoGoSource))?;
        let binary = build_dir.join(if cfg!(windows) {
            "script.exe"
        } else {
            "script"
        });
        let mut build = command(program, build_dir);
        build
            .env("GOWORK", "off")
            .arg("build")
            .arg("-o")
            .arg(&binary)
            .arg(source);
        commands.push(build);
        let mut run = command(&binary, cwd);
        run.args(&args[2..]);
        commands.push(run);
    } else {
        let mut run = command(program, cwd);
        #[cfg(windows)]
        if raw_args {
            use std::os::windows::process::CommandExt;
            for arg in args {
                run.raw_arg(arg);
            }
        } else {
            run.args(args);
        }
        // Batch scripts only run on Windows.
        #[cfg(not(windows))]
        {
            let _ = raw_args;
            run.args(args);
        }
        commands.push(run);
    }
    Ok(commands)
}

// Bounded diagnostic tail retained by the relay.
const RELAY_TAIL_BYTES: usize = 64;

fn read_supervisor_request<R: Read>(reader: &mut R) -> Result<SupervisorRequest, RunnerError> {
    let mut length = [0_u8; 8];
    reader.read_exact(&mut length)?;
    let length = u64::from_le_bytes(length);
    if length > MAX_SUPERVISOR_REQUEST_BYTES {
        return Err(RunnerError::SupervisorProtocol(
            SupervisorFault::RequestTooLarge,
        ));
    }
    let length = usize::try_from(length)
        .map_err(|_| RunnerError::SupervisorProtocol(SupervisorFault::RequestTooLarge))?;
    let mut bytes = vec![0_u8; length];
    reader.read_exact(&mut bytes)?;
    weaver_json::from_slice(&bytes).map_err(|error| {
        RunnerError::SupervisorProtocol(SupervisorFault::Request(error.to_string()))
    })
}

fn relay_thread<R, W>(
    mut reader: R,
    mut writer: W,
    parent_pipe_lost: Arc<AtomicBool>,
) -> std::thread::JoinHandle<Vec<u8>>
where
    R: Read + Send + 'static,
    W: Write + Send + 'static,
{
    std::thread::spawn(move || {
        let mut buffer = [0_u8; 16 * 1024];
        // The end of what was relayed, for a caller that reads the last line.
        let mut tail = Vec::new();
        loop {
            let count = match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => count,
                Err(_) => break,
            };
            if writer.write_all(&buffer[..count]).is_err() || writer.flush().is_err() {
                parent_pipe_lost.store(true, Ordering::Release);
                break;
            }
            tail.extend_from_slice(&buffer[..count]);
            let excess = tail.len().saturating_sub(RELAY_TAIL_BYTES);
            tail.drain(..excess);
        }
        tail
    })
}

fn terminate_on_parent_pipe_loss(_child: &mut std::process::Child) {
    #[cfg(unix)]
    {
        // SAFETY: the supervisor is launched as the leader of a dedicated process group;
        // signaling group zero terminates the supervisor and all of its descendants.
        unsafe {
            libc::kill(0, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = _child.kill();
    }
}

// The arguments and environment the adapter hands a post-processing script,
// without the platform environment it inherits.
pub fn adapter_contract(
    request: &ScriptExecutionRequest,
) -> Result<(Vec<String>, BTreeMap<String, String>), RunnerError> {
    let mut env = BTreeMap::new();
    let args = adapter_environment_and_args(request, &mut env)?
        .into_iter()
        .map(|value| {
            value
                .into_string()
                .map_err(|_| RunnerError::InvalidEnvironment)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let env = env
        .into_iter()
        .map(|(key, value)| {
            let key = key
                .into_os()
                .into_string()
                .map_err(|_| RunnerError::InvalidEnvironment)?;
            let value = value
                .into_os()
                .into_string()
                .map_err(|_| RunnerError::InvalidEnvironment)?;
            Ok((key, value))
        })
        .collect::<Result<_, RunnerError>>()?;
    Ok((args, env))
}

#[cfg(test)]
pub(crate) fn exit_disposition_for_test(exit_code: Option<i32>) -> ExecutionDisposition {
    exit_disposition(exit_code)
}

#[cfg(test)]
pub(crate) fn bounded_output_for_test(lines: Vec<Vec<u8>>) -> (Vec<u8>, bool) {
    let mut captured = BoundedOutput::default();
    for line in lines {
        captured.push(line);
    }
    let truncated = captured.truncated;
    (captured.into_bytes(), truncated)
}

#[cfg(test)]
pub(crate) fn redact_bytes_for_test(input: &[u8], secrets: &[Vec<u8>]) -> Vec<u8> {
    redact_bytes(input, secrets)
}

#[cfg(test)]
pub(crate) fn cancellation_grace_for_test(grace: Duration) -> Duration {
    user_cancellation_grace(grace)
}

#[cfg(test)]
mod confinement_tests {
    use super::*;

    #[test]
    fn a_preamble_reads_back_as_it_was_written() {
        let causes = [
            UnconfinedCause::NotLinux,
            UnconfinedCause::KernelTooOld,
            UnconfinedCause::Disabled,
            UnconfinedCause::Refused,
            UnconfinedCause::TurnedOff,
        ];
        let every = [
            Preamble::Launched(Confinement::Enforced),
            Preamble::Launched(Confinement::NotRecorded),
        ]
        .into_iter()
        .chain(causes.map(|cause| Preamble::Launched(Confinement::Unconfined(cause))))
        .chain(causes.map(Preamble::Withheld));
        for preamble in every {
            assert_eq!(Preamble::decode(&preamble.encode()), Some(preamble));
        }
        let mut unknown = Preamble::Launched(Confinement::Enforced).encode();
        unknown[Preamble::LEN - 2] = b'?';
        assert_eq!(Preamble::decode(&unknown), None);
        // A withheld script is never reported as confined.
        let mut enforced = Preamble::Withheld(UnconfinedCause::Refused).encode();
        enforced[Preamble::LEN - 2] = Confinement::Enforced.wire();
        assert_eq!(Preamble::decode(&enforced), None);
    }

    // The line that says so is told from output that only begins like it.
    #[tokio::test]
    async fn a_launch_that_failed_is_not_reported_as_one() {
        let launched = Preamble::Launched(Confinement::Enforced);
        let captured = async |after: &[u8]| {
            let mut stream = launched.encode().to_vec();
            stream.extend(after);
            let output = Arc::new(Mutex::new(BoundedOutput::default()));
            let preamble = capture_supervised_stdout(
                stream.as_slice(),
                output.clone(),
                CapturePolicy::default(),
            )
            .await
            .unwrap();
            let output = std::mem::take(&mut *output.lock().unwrap());
            (preamble, output.into_bytes())
        };
        assert_eq!(captured(Preamble::NOT_STARTED).await, (None, Vec::new()));
        for printed in [
            &b""[..],
            b"w",
            b"hello\n",
            &Preamble::NOT_STARTED[..Preamble::NOT_STARTED.len() - 1],
            b"weaver-script-not-started-v3\nmore\n",
        ] {
            assert_eq!(captured(printed).await, (Some(launched), printed.to_vec()));
        }
    }

    #[test]
    fn a_private_temp_dir_replaces_every_name_for_one() {
        let text = |value: &str| OsString::from(value);
        let mut env = vec![
            (text("TMPDIR"), text("/tmp")),
            (text("PATH"), text("/usr/bin")),
            (text("TMP"), text("/var/tmp")),
            (text("NZBOP_TEMPDIR"), text("/tmp")),
        ];
        use_temp_dir(&mut env, Path::new("/data/private"));
        env.sort();
        assert_eq!(
            env,
            [
                (text("NZBOP_TEMPDIR"), text("/data/private")),
                (text("NZBOP_TempDir"), text("/data/private")),
                (text("PATH"), text("/usr/bin")),
                (text("TEMP"), text("/data/private")),
                (text("TMP"), text("/data/private")),
                (text("TMPDIR"), text("/data/private")),
            ]
        );
    }

    #[test]
    fn a_run_brings_its_directories_and_the_policy() {
        let facts = CompatibilityFacts {
            data_dir: Some("/config".into()),
            intermediate_dir: Some("/config/intermediate".into()),
            complete_dir: Some("/downloads".into()),
            app_dir: Some("/app".into()),
            final_directory_override: Some("/media/moved".into()),
            ..Default::default()
        };
        let policy = ConfinementPolicy {
            mode: ConfinementMode::Required,
            config_dir: Some("/state".into()),
            paths: Arc::from([PathBuf::from("/mnt/library")]),
            category_dirs: vec!["/media/tv".into()],
            scratch_dir: Some("/config/script-scan-a1".into()),
        };
        let inputs_with = |policy: &ConfinementPolicy, facts: &CompatibilityFacts, go_run| {
            confinement_inputs(
                policy,
                facts,
                "/config/scripts".into(),
                Path::new("/usr/bin/python3"),
                vec!["/downloads/job".into()],
                go_run,
            )
            .unwrap()
        };
        let inputs = |go_run| inputs_with(&policy, &facts, go_run);
        let data_dir = std::path::absolute("/config").unwrap();
        let plain = inputs(false);
        assert_eq!(
            plain.job_dirs,
            [
                std::path::absolute("/downloads/job").unwrap(),
                std::path::absolute("/media/moved").unwrap(),
            ]
        );
        assert_eq!(
            plain.download_roots,
            [
                PathBuf::from("/downloads"),
                PathBuf::from("/config/intermediate"),
                PathBuf::from("/media/tv"),
            ]
        );
        assert_eq!(plain.scratch_dir, policy.scratch_dir);
        assert_eq!(plain.data_dir.as_deref(), Some(data_dir.as_path()));
        assert_eq!(plain.config_dir, policy.config_dir);
        assert_eq!(plain.operator_paths, policy.paths.to_vec());
        assert_eq!(plain.go_dirs, Vec::<PathBuf>::new());
        assert_eq!(plain.temp_dir.is_some(), confinement::SUPPORTED);
        assert_eq!(plain.app_dir, facts.app_dir);
        // A run that is not told where the program is may read it all the same.
        let event = inputs_with(
            &ConfinementPolicy {
                mode: ConfinementMode::Off,
                ..policy.clone()
            },
            &CompatibilityFacts::default(),
            false,
        );
        assert_eq!(event.app_dir, program_dir());
        assert!(event.app_dir.is_some());
        // Nothing is prepared for a run that will not be confined.
        assert_eq!(event.temp_dir, None);
        assert_eq!(
            inputs(true).go_dirs,
            [
                data_dir.join(GO_BUILD_CACHE_DIR),
                data_dir.join(GO_BUILD_OUTPUT_DIR)
            ]
        );
    }

    // The names the shell gives itself are all a supervisor started from a
    // process with an environment of its own can see.
    #[cfg(unix)]
    #[test]
    fn the_supervisor_starts_with_an_empty_environment() {
        let directory = tempfile::tempdir().unwrap();
        // The shell reads its argument as a script beside it.
        std::fs::write(directory.path().join(SUPERVISOR_ARG), "export -p\n").unwrap();
        assert!(std::env::var_os("PATH").is_some());
        let output = supervisor_command(Path::new("/bin/sh"))
            .current_dir(directory.path())
            .output()
            .unwrap();
        assert!(output.status.success());
        let exported = String::from_utf8(output.stdout).unwrap();
        let names: Vec<_> = exported
            .lines()
            .filter_map(|line| line.strip_prefix("export "))
            .filter_map(|line| line.split('=').next())
            .filter(|name| !["PWD", "OLDPWD", "SHLVL", "_"].contains(name))
            .collect();
        assert_eq!(names, Vec::<&str>::new());
    }

    #[test]
    fn only_a_refusal_for_the_sandbox_says_why_a_run_was_unconfined() {
        assert_eq!(
            RunnerError::ConfinementRequired(UnconfinedCause::Disabled).confinement(),
            Confinement::Unconfined(UnconfinedCause::Disabled)
        );
        assert_eq!(
            RunnerError::InvalidEntrypoint.confinement(),
            Confinement::NotRecorded
        );
    }
}

#[cfg(test)]
mod capture_tests {
    use super::*;
    use crate::post_processing::directives::Directive;

    #[tokio::test]
    async fn capture_without_event_policy_retains_redacted_lines_without_structured_events() {
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        let (sender, mut receiver) = mpsc::channel(4);
        let policy = CapturePolicy {
            secrets: Arc::new(vec![b"private-value".to_vec()]),
            event: None,
            events: Some(sender),
            tap: None,
        };
        let input = b"ordinary private-value\r\n[INFO] private-value\n[NZB] NZBPR_Token=private-value\nunterminated private-value";
        capture_stream(input.as_slice(), output.clone(), policy)
            .await
            .unwrap();
        assert!(receiver.recv().await.is_none());
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        assert!(!captured.truncated);
        assert_eq!(
            String::from_utf8(captured.into_bytes()).unwrap(),
            "ordinary [REDACTED]\r\n[INFO] [REDACTED]\n[NZB] NZBPR_Token=[REDACTED]\nunterminated [REDACTED]"
        );
    }

    #[tokio::test]
    async fn credential_bearing_source_urls_are_redacted_before_log_emission() {
        let url = "https://account:password123@example.invalid/file?api_key=token123";
        let aws_url = "https://example.invalid/file?X-Amz-Signature=awssecret123";
        let google_url = "https://example.invalid/file?X-Goog-Signature=googsecret123";
        let mut secrets = Vec::new();
        append_source_url_secrets(&mut secrets, url);
        append_source_url_secrets(&mut secrets, aws_url);
        append_source_url_secrets(&mut secrets, google_url);
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        let (sender, mut receiver) = mpsc::channel(4);
        let policy = CapturePolicy {
            secrets: Arc::new(secrets),
            event: Some(ScriptEventLabel::Scan),
            events: Some(sender),
            tap: None,
        };
        let lines = format!(
            "[INFO] {url}\n[WARNING] password123 token123 awssecret123 googsecret123\n[INFO] {aws_url}\n[INFO] {google_url}\n"
        );
        capture_stream(lines.as_bytes(), output.clone(), policy)
            .await
            .unwrap();
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Log {
                level: crate::post_processing::directives::ScriptLogLevel::Info,
                text: "[REDACTED]".into(),
            })
        );
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Log {
                level: crate::post_processing::directives::ScriptLogLevel::Warning,
                text: "[REDACTED] [REDACTED] [REDACTED] [REDACTED]".into(),
            })
        );
        for _ in 0..2 {
            assert_eq!(
                receiver.recv().await,
                Some(ScriptOutputEvent::Log {
                    level: crate::post_processing::directives::ScriptLogLevel::Info,
                    text: "[REDACTED]".into(),
                })
            );
        }
        assert!(receiver.recv().await.is_none());
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        let text = String::from_utf8(captured.into_bytes()).unwrap();
        assert!(!text.contains(url));
        assert!(!text.contains("password123"));
        assert!(!text.contains("token123"));
        assert!(!text.contains("awssecret123"));
        assert!(!text.contains("googsecret123"));

        let benign = "https://example.invalid/file?page=2";
        let mut secrets = Vec::new();
        append_source_url_secrets(&mut secrets, benign);
        assert!(secrets.is_empty());
        assert_eq!(redact_string(benign, &secrets), benign);
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn cancellation_kills_a_descendant_that_ignores_term() {
        use std::os::unix::process::CommandExt;

        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(r#"sh -c 'trap "" TERM; printf ready; while :; do :; done' & wait"#)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        command.as_std_mut().process_group(0);
        let mut supervisor = command.spawn().unwrap();
        let pid = supervisor.id();
        let mut output = supervisor.stdout.take().unwrap();
        let mut ready = [0; 5];
        output.read_exact(&mut ready).await.unwrap();
        assert_eq!(&ready, b"ready");

        terminate_supervisor(&mut supervisor, pid, Duration::from_secs(1))
            .await
            .unwrap();
        // The descendant holds this pipe directly. EOF proves it exited;
        // merely observing the supervisor exit cannot establish that.
        let mut remainder = Vec::new();
        output.read_to_end(&mut remainder).await.unwrap();
        assert!(remainder.is_empty());
    }

    #[tokio::test]
    async fn multiline_secrets_are_redacted_before_capture_events_leave() {
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        let (sender, mut receiver) = mpsc::channel(8);
        let policy = CapturePolicy {
            secrets: Arc::new(vec![b"secret-alpha\r\n\r\nsecret-beta".to_vec()]),
            event: Some(ScriptEventLabel::Scan),
            events: Some(sender),
            tap: None,
        };
        let input = b"secret-alpha\r\n\r\nsecret-beta\n[INFO] secret-alpha\n[NZB] NZBPR_Token=secret-beta\n";
        capture_stream(input.as_slice(), output.clone(), policy)
            .await
            .unwrap();
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Log {
                level: crate::post_processing::directives::ScriptLogLevel::Info,
                text: "[REDACTED]".into(),
            })
        );
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Directive(Directive::Parameter {
                name: "Token".into(),
                value: "[REDACTED]".into(),
            }))
        );
        assert!(receiver.recv().await.is_none());
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        let text = String::from_utf8(captured.into_bytes()).unwrap();
        assert!(!text.contains("secret-alpha"));
        assert!(!text.contains("secret-beta"));
        assert!(text.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn capture_redacts_before_directives_and_keeps_only_the_tail_of_oversized_lines() {
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        let (sender, mut receiver) = mpsc::channel(8);
        let policy = CapturePolicy {
            secrets: Arc::new(vec![b"sensitive-value".to_vec()]),
            event: Some(ScriptEventLabel::Scan),
            events: Some(sender),
            tap: None,
        };
        let mut input = b"[NZB] NZBPR_Token=sensitive-value\n[INFO] sensitive-value\r\n".to_vec();
        input.extend_from_slice(b"[NZB] NZBPR_TooLong=");
        input.extend(vec![b'x'; MAX_LOGICAL_LINE_BYTES]);
        input.extend_from_slice(b"\n[NZB] NZBPR_After=yes\n");
        capture_stream(input.as_slice(), output.clone(), policy)
            .await
            .unwrap();
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Directive(Directive::Parameter {
                name: "Token".into(),
                value: "[REDACTED]".into()
            }))
        );
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Log {
                level: crate::post_processing::directives::ScriptLogLevel::Info,
                text: "[REDACTED]".into()
            })
        );
        assert_eq!(
            receiver.recv().await,
            Some(ScriptOutputEvent::Directive(Directive::Parameter {
                name: "After".into(),
                value: "yes".into()
            }))
        );
        assert!(receiver.recv().await.is_none());
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        assert!(captured.truncated);
        let text = String::from_utf8(captured.into_bytes()).unwrap();
        assert!(!text.contains("sensitive-value"));
        assert!(!text.contains("[INFO]"));
        assert!(!text.contains("TooLong"));
        assert!(
            text.ends_with("xxxx\n"),
            "the line's tail is kept as output"
        );
    }

    // Run `input` through capture without directive reading.
    async fn capture(input: &[u8], secrets: Vec<Vec<u8>>) -> (Vec<u8>, bool, u64) {
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        let policy = CapturePolicy {
            secrets: Arc::new(secrets),
            ..Default::default()
        };
        capture_stream(input, output.clone(), policy).await.unwrap();
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        let (truncated, written) = (captured.truncated, captured.written);
        (captured.into_bytes(), truncated, written)
    }

    const CAP: usize = MAX_SCRIPT_OUTPUT_BYTES as usize;

    fn tail(input: &[u8]) -> &[u8] {
        &input[input.len().saturating_sub(CAP)..]
    }

    #[tokio::test]
    async fn many_short_lines_keep_exactly_the_last_32_kib() {
        let input = (0..10_000)
            .flat_map(|i| format!("line {i}\n").into_bytes())
            .collect::<Vec<_>>();
        let (kept, truncated, written) = capture(&input, Vec::new()).await;
        assert!(truncated);
        assert_eq!(kept.len(), CAP);
        assert_eq!(kept, tail(&input));
        assert_eq!(written, input.len() as u64);
    }

    #[tokio::test]
    async fn a_line_larger_than_the_ring_keeps_its_last_32_kib() {
        // Larger than the ring but still read whole for directives.
        let mut input = b"head-marker ".to_vec();
        input.extend((0..36 * 1024).map(|i| b'a' + (i % 26) as u8));
        input.push(b'\n');
        assert!(input.len() <= MAX_LOGICAL_LINE_BYTES);
        let (kept, truncated, written) = capture(&input, Vec::new()).await;
        assert!(truncated);
        assert_eq!(kept, tail(&input));
        assert_eq!(written, input.len() as u64);

        // Past the directive limit, so held only as its tail while it arrives.
        let mut input = b"head-marker ".to_vec();
        input.extend((0..300 * 1024).map(|i| b'a' + (i % 26) as u8));
        input.extend_from_slice(b" end\n");
        let (kept, truncated, written) = capture(&input, Vec::new()).await;
        assert!(truncated);
        assert_eq!(kept, tail(&input));
        assert_eq!(written, input.len() as u64);
    }

    #[tokio::test]
    async fn a_stream_without_a_trailing_newline_keeps_its_tail() {
        let mut input = (0..5_000)
            .flat_map(|i| format!("row {i}\n").into_bytes())
            .collect::<Vec<_>>();
        input.extend_from_slice(b"unterminated last words");
        let (kept, truncated, _) = capture(&input, Vec::new()).await;
        assert!(truncated);
        assert_eq!(kept, tail(&input));
        assert!(kept.ends_with(b"unterminated last words"));

        let mut input = b"x".repeat(100 * 1024);
        input.extend_from_slice(b"no newline at all");
        let (kept, truncated, _) = capture(&input, Vec::new()).await;
        assert!(truncated);
        assert_eq!(kept, tail(&input));
    }

    #[tokio::test]
    async fn a_character_straddling_the_cut_is_dropped_whole() {
        // A two- and a three-byte character, each with its second byte the
        // first of the last 32 KiB.
        for prefix in ["\u{e9}".as_bytes().to_vec(), "\u{20ac}".as_bytes().to_vec()] {
            let mut input = b"older\n".to_vec();
            input.extend_from_slice(&prefix);
            input.extend(std::iter::repeat_n(b'z', CAP - prefix.len()));
            input.push(b'\n');
            let (kept, truncated, _) = capture(&input, Vec::new()).await;
            assert!(truncated);
            let text = String::from_utf8(kept.clone()).expect("the cut is on a boundary");
            assert!(!text.contains('\u{fffd}'));
            assert_eq!(kept, &input[input.len() - CAP + prefix.len() - 1..]);
            assert!(kept.len() < CAP);
        }

        // The same holds for a line held only as its tail.
        let mut input = "\u{20ac}".repeat(40 * 1024).into_bytes();
        input.push(b'\n');
        let (kept, truncated, _) = capture(&input, Vec::new()).await;
        assert!(truncated);
        let text = String::from_utf8(kept.clone()).expect("the cut is on a boundary");
        assert!(text.chars().all(|c| c == '\u{20ac}' || c == '\n'));
        assert!(tail(&input).ends_with(&kept));
    }

    #[tokio::test]
    async fn output_of_exactly_32_kib_is_kept_whole() {
        let mut input = b"q".repeat(CAP - 1);
        input.push(b'\n');
        let (kept, truncated, written) = capture(&input, Vec::new()).await;
        assert!(!truncated, "nothing was dropped");
        assert_eq!(kept, input);
        assert_eq!(written, CAP as u64);

        input.push(b'!');
        let (kept, truncated, _) = capture(&input, Vec::new()).await;
        assert!(truncated, "one byte was dropped");
        assert_eq!(kept, &input[1..]);
    }

    #[tokio::test]
    async fn stdout_and_stderr_share_one_ring_in_arrival_order() {
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        // stdout, stderr, stdout: each stream's capture writes the one ring.
        for text in ["first\n", "second\n", "third\n"] {
            capture_stream(text.as_bytes(), output.clone(), CapturePolicy::default())
                .await
                .unwrap();
        }
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        assert_eq!(captured.into_bytes(), b"first\nsecond\nthird\n");
    }

    #[tokio::test]
    async fn a_secret_cut_by_the_tail_of_an_oversized_line_is_not_kept_in_part() {
        let secret = b"very-secret-token-value".to_vec();
        // Place the secret so the last 32 KiB begins in its middle.
        let mut input = b"y".repeat(100 * 1024);
        input.extend_from_slice(&secret);
        input.extend(std::iter::repeat_n(b'y', CAP - 5));
        input.push(b'\n');
        let (kept, truncated, _) = capture(&input, vec![secret.clone()]).await;
        assert!(truncated);
        assert_eq!(kept.len(), CAP);
        // Cut at the same place without redaction, the kept bytes would begin
        // with the secret's last four.
        assert!(tail(&input).starts_with(b"alue"));
        let text = String::from_utf8(kept).unwrap();
        assert!(!text.contains("alue"), "{}", &text[..16]);
        assert!(text.ends_with("yyy\n"));
    }

    // Feed `input` to capture through a pipe and return the most the ring
    // and the unfinished line ever held at once.
    async fn peak_held(input: Vec<u8>) -> (usize, Vec<u8>) {
        let output = Arc::new(Mutex::new(BoundedOutput::default()));
        let (mut writer, reader) = tokio::io::duplex(READ_CHUNK_BYTES);
        let feed = tokio::spawn(async move {
            writer.write_all(&input).await.unwrap();
            input
        });
        capture_stream(reader, output.clone(), CapturePolicy::default())
            .await
            .unwrap();
        let input = feed.await.unwrap();
        let captured = Arc::try_unwrap(output).ok().unwrap().into_inner().unwrap();
        assert_eq!(captured.pending, 0, "nothing is left unaccounted");
        assert_eq!(captured.written, input.len() as u64);
        let peak = captured.peak;
        assert_eq!(captured.into_bytes(), tail(&input));
        (peak, input)
    }

    #[tokio::test]
    async fn megabytes_of_output_never_hold_more_than_the_ring_and_one_read() {
        let bound = CAP + READ_CHUNK_BYTES;
        let lines = (0..400_000)
            .flat_map(|i| format!("progress {i} of many\n").into_bytes())
            .collect::<Vec<_>>();
        assert!(lines.len() > 4 * 1024 * 1024);
        let (peak, _) = peak_held(lines).await;
        assert!(peak <= bound, "held {peak} bytes");
        assert!(peak >= CAP, "the ring was full");

        let unbroken = (0..6 * 1024 * 1024)
            .map(|i| b'a' + (i % 26) as u8)
            .collect::<Vec<_>>();
        let (peak, _) = peak_held(unbroken).await;
        assert!(peak <= bound, "held {peak} bytes");

        // Long lines that each need more than one read, then short ones.
        let mut mixed = Vec::new();
        for i in 0..200 {
            mixed.extend(std::iter::repeat_n(b'm', 20_000 + i * 97));
            mixed.push(b'\n');
            mixed.extend_from_slice(b"short\n");
        }
        let (peak, _) = peak_held(mixed).await;
        assert!(peak <= bound, "held {peak} bytes");
    }

    #[tokio::test]
    async fn a_secret_longer_than_a_read_cut_by_the_tail_is_not_kept_in_part() {
        let secret = (0..12 * 1024)
            .map(|i| b'A' + (i % 26) as u8)
            .collect::<Vec<_>>();
        // Its first bytes fall before what the capture still holds, and its
        // last 100 are the first of the last 32 KiB.
        let mut input = b"z".repeat(100 * 1024);
        input.extend_from_slice(&secret);
        input.extend(std::iter::repeat_n(b'z', CAP - 101));
        input.push(b'\n');
        assert_eq!(&tail(&input)[..100], &secret[secret.len() - 100..]);
        let (kept, truncated, _) = capture(&input, vec![secret.clone()]).await;
        assert!(truncated);
        assert!(kept.len() <= CAP);
        assert!(kept.starts_with(REDACTED));
        assert!(
            kept[REDACTED.len()..]
                .iter()
                .all(|byte| !byte.is_ascii_uppercase()),
            "no byte of the secret is kept"
        );
    }

    #[test]
    fn the_ring_never_holds_more_than_it_hands_over() {
        let mut ring = BoundedOutput::default();
        for size in [1, CAP - 1, 7, CAP + 9, 3] {
            ring.push(vec![b'k'; size]);
            assert!(ring.ring.len() <= CAP);
        }
        assert!(ring.truncated);
        assert_eq!(ring.into_bytes().len(), CAP);
    }
}

#[cfg(test)]
mod go_run_tests {
    use super::*;
    use std::ffi::OsStr;

    #[test]
    fn a_run_identity_debug_print_hides_the_token() {
        let identity = RunIdentity {
            token: Some("secret-run-token".into()),
            ..RunIdentity::default()
        };
        let printed = format!("{identity:?}");
        assert!(!printed.contains("secret-run-token") && printed.contains("<redacted>"));
    }

    fn text_env(env: BTreeMap<OsStringWire, OsStringWire>) -> BTreeMap<String, String> {
        env.into_iter()
            .map(|(key, value)| (key.0, value.0))
            .collect()
    }

    #[test]
    fn a_go_source_file_is_handed_to_go_run() {
        let entrypoint = Path::new("/scripts/Report.GO");
        assert!(is_go_source(entrypoint));
        assert!(!is_go_source(Path::new("/scripts/go")));
        let (program, args) = resolve_program(entrypoint, &InterpreterConfig::default()).unwrap();
        assert_eq!(program, Path::new("go"));
        assert_eq!(args, ["run", "/scripts/Report.GO"]);

        let configured = InterpreterConfig {
            go: Some(PathBuf::from("/opt/go/bin/go")),
            ..InterpreterConfig::default()
        };
        let (program, args) = resolve_program(entrypoint, &configured).unwrap();
        assert_eq!(program, Path::new("/opt/go/bin/go"));
        assert_eq!(args, ["run", "/scripts/Report.GO"]);
    }

    #[test]
    fn go_run_builds_into_a_cache_under_the_data_directory_and_stays_off_the_network() {
        let data = tempfile::tempdir().unwrap();
        let mut env = BTreeMap::new();
        let facts = CompatibilityFacts {
            data_dir: Some(data.path().into()),
            ..CompatibilityFacts::default()
        };
        insert_go_environment(&mut env, &facts, None).unwrap();
        let env = text_env(env);
        assert_eq!(
            Path::new(&env["GOCACHE"]),
            data.path().join(".weaver-go-cache")
        );
        assert_eq!(env["GOPROXY"], "off");
        assert_eq!(env.len(), 2);

        // Go refuses a cache path that is not absolute.
        let mut env = BTreeMap::new();
        let facts = CompatibilityFacts {
            data_dir: Some(PathBuf::from("data")),
            ..CompatibilityFacts::default()
        };
        insert_go_environment(&mut env, &facts, None).unwrap();
        let cache = PathBuf::from(&text_env(env)["GOCACHE"]);
        assert!(cache.is_absolute());
        assert!(cache.ends_with("data/.weaver-go-cache"));

        // Without a data directory Go is left to find its own cache.
        let mut env = BTreeMap::new();
        insert_go_environment(&mut env, &CompatibilityFacts::default(), None).unwrap();
        assert_eq!(
            text_env(env),
            BTreeMap::from([("GOPROXY".to_string(), "off".to_string())])
        );
    }

    struct Installed;

    impl ManagedInterpreters for Installed {
        fn python(&self) -> Option<PathBuf> {
            Some(PathBuf::from("/data/runtimes/python/3/bin/python3"))
        }
        fn go(&self) -> Option<ManagedGo> {
            Some(ManagedGo {
                program: PathBuf::from("/data/runtimes/go/1/bin/go"),
                root: PathBuf::from("/data/runtimes/go/1"),
            })
        }
    }

    #[test]
    fn an_interpreter_is_the_operators_then_the_installed_one_then_a_plain_name() {
        let mut settings = PostProcessingSettings::default();
        let bare = InterpreterConfig::resolve(&settings, None);
        assert_eq!((bare.python, bare.go, bare.go_root), (None, None, None));

        let managed = InterpreterConfig::resolve(&settings, Some(&Installed));
        assert_eq!(managed.python, Installed.python());
        assert_eq!(managed.go, Installed.go().map(|go| go.program));
        assert_eq!(managed.go_root, Installed.go().map(|go| go.root));

        settings.python_interpreter = Some("/opt/python3".into());
        settings.go_interpreter = Some("/opt/go".into());
        let configured = InterpreterConfig::resolve(&settings, Some(&Installed));
        assert_eq!(
            configured.python.as_deref(),
            Some(Path::new("/opt/python3"))
        );
        assert_eq!(configured.go.as_deref(), Some(Path::new("/opt/go")));
        assert_eq!(configured.go_root, None);
    }

    #[cfg(unix)]
    #[test]
    fn an_installed_go_is_told_its_root_and_never_takes_another_toolchain() {
        let mut env = BTreeMap::new();
        insert_go_environment(
            &mut env,
            &CompatibilityFacts::default(),
            Some(Path::new("/data/runtimes/go/1")),
        )
        .unwrap();
        assert_eq!(
            text_env(env),
            BTreeMap::from([
                ("GOPROXY".to_string(), "off".to_string()),
                ("GOROOT".to_string(), "/data/runtimes/go/1".to_string()),
                ("GOTOOLCHAIN".to_string(), "local".to_string()),
            ])
        );
    }

    #[test]
    fn a_go_script_is_built_away_from_the_download_and_run_in_it() {
        let job = Path::new("/downloads/job");
        let build_dir = Path::new("/data/.weaver-go-build/one");
        let args = [
            OsString::from("run"),
            OsString::from("/scripts/report.go"),
            OsString::from("first"),
        ];
        let env = [(OsString::from("PATH"), OsString::from("/bin"))];
        let commands = supervisor_commands(
            Path::new("/opt/go/bin/go"),
            &args,
            &env,
            job,
            false,
            Some(build_dir),
        )
        .unwrap();
        let [build, run] = commands.as_slice() else {
            panic!("a Go script is built, then run");
        };
        let envs = |command: &std::process::Command| {
            command
                .get_envs()
                .map(|(key, value)| (key.to_owned(), value.map(OsStr::to_owned)))
                .collect::<Vec<_>>()
        };

        assert_eq!(build.get_program(), "/opt/go/bin/go");
        assert_eq!(build.get_current_dir(), Some(build_dir));
        let binary = build_dir.join(if cfg!(windows) {
            "script.exe"
        } else {
            "script"
        });
        assert_eq!(
            build.get_args().collect::<Vec<_>>(),
            [
                OsStr::new("build"),
                OsStr::new("-o"),
                binary.as_os_str(),
                OsStr::new("/scripts/report.go"),
            ]
        );
        assert_eq!(
            envs(build),
            [
                ("GOWORK".into(), Some("off".into())),
                ("PATH".into(), Some("/bin".into())),
            ]
        );

        assert_eq!(run.get_program(), binary.as_os_str());
        assert_eq!(run.get_current_dir(), Some(job));
        assert_eq!(run.get_args().collect::<Vec<_>>(), [OsStr::new("first")]);
        assert_eq!(envs(run), [("PATH".into(), Some("/bin".into()))]);
    }

    #[test]
    fn a_script_without_a_build_runs_in_the_download() {
        let job = Path::new("/downloads/job");
        let args = [
            OsString::from("/scripts/report.py"),
            OsString::from("first"),
        ];
        let env = [(OsString::from("PATH"), OsString::from("/bin"))];
        let commands =
            supervisor_commands(Path::new("python3"), &args, &env, job, false, None).unwrap();
        let [run] = commands.as_slice() else {
            panic!("a script is only run");
        };
        assert_eq!(run.get_program(), "python3");
        assert_eq!(run.get_current_dir(), Some(job));
        assert_eq!(
            run.get_args().collect::<Vec<_>>(),
            [OsStr::new("/scripts/report.py"), OsStr::new("first")]
        );
        assert_eq!(
            run.get_envs()
                .map(|(key, value)| (key.to_owned(), value.map(OsStr::to_owned)))
                .collect::<Vec<_>>(),
            [("PATH".into(), Some("/bin".into()))]
        );
    }

    #[test]
    fn batch_scripts_receive_escaped_download_arguments() {
        let entrypoint = Path::new(r"C:\scripts\trusted.cmd");
        let (_, mut args) = resolve_program(entrypoint, &InterpreterConfig::default()).unwrap();
        let raw = append_script_arguments(
            entrypoint,
            &mut args,
            vec![
                OsString::from("name&command%PATH%value"),
                OsString::from(r#"say "hi"|more"#),
                OsString::from(r"C:\complete\job name\"),
                OsString::from("plain-1.0"),
                OsString::new(),
                OsString::from("a^b<c>d"),
            ],
        )
        .unwrap();
        assert!(raw);
        assert_eq!(
            args,
            [
                "/D",
                "/V:OFF",
                "/S",
                "/C",
                concat!(
                    r#"""C:\scripts\trusted.cmd" "#,
                    r#""name&command%%cd:~,%PATH%%cd:~,%value" "#,
                    r#""say ""hi""|more" "#,
                    r#""C:\complete\job name\\" "#,
                    r#"plain-1.0 "#,
                    r#""" "#,
                    r#""a^b<c>d""#,
                    r#"""#,
                ),
            ]
        );
        for line_break in ["one\ntwo", "one\rtwo"] {
            assert!(matches!(
                append_script_arguments(
                    entrypoint,
                    &mut Vec::new(),
                    vec![OsString::from(line_break)],
                ),
                Err(RunnerError::InvalidBatchArgument)
            ));
        }

        let mut args = vec![OsString::from("script.py")];
        assert!(
            !append_script_arguments(
                Path::new("script.py"),
                &mut args,
                vec![OsString::from("a&b")],
            )
            .unwrap()
        );
        assert_eq!(args, ["script.py", "a&b"]);
        assert!(
            resolve_program(
                Path::new("/scripts/unsafe%name.cmd"),
                &InterpreterConfig::default()
            )
            .is_err()
        );
    }

    #[test]
    fn a_relay_keeps_the_end_of_what_it_passed_on() {
        let lost = Arc::new(AtomicBool::new(false));
        let mut input = vec![b'x'; 40 * 1024];
        input.extend_from_slice(b"\nexit status 93\n");
        let tail = relay_thread(io::Cursor::new(input), io::sink(), lost.clone())
            .join()
            .unwrap();
        assert_eq!(tail.len(), RELAY_TAIL_BYTES);
        assert!(tail.ends_with(b"exit status 93\n"));

        let tail = relay_thread(io::Cursor::new(b"short".to_vec()), io::sink(), lost.clone())
            .join()
            .unwrap();
        assert_eq!(tail, b"short");
        assert!(!lost.load(Ordering::Acquire));
    }
}

#[cfg(windows)]
struct WindowsJob(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
impl WindowsJob {
    fn assign_current_process() -> Result<Self, RunnerError> {
        use std::mem::size_of;
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        // SAFETY: Windows API calls receive initialized structures and valid process handles.
        unsafe {
            let handle = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if handle.is_null() {
                return Err(io::Error::last_os_error().into());
            }
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(
                handle,
                JobObjectExtendedLimitInformation,
                &info as *const _ as *const _,
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            ) == 0
                || AssignProcessToJobObject(handle, GetCurrentProcess()) == 0
            {
                let error = io::Error::last_os_error();
                CloseHandle(handle);
                return Err(error.into());
            }
            Ok(Self(handle))
        }
    }
}

#[cfg(windows)]
impl Drop for WindowsJob {
    fn drop(&mut self) {
        // SAFETY: handle is owned by this guard and closed exactly once.
        unsafe { windows_sys::Win32::Foundation::CloseHandle(self.0) };
    }
}
