// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Orchestration for one in-application upgrade run.
//
// The mechanics all live in the shared `application-updater` crate. What is
// here is the part that belongs to Weaver: admission (is this deployment
// allowed to upgrade itself, and is the asked-for release the one the release
// checker actually found), the single run of state the UI watches, its
// persistence across a restart, and the journal recovery that decides on the
// next boot whether the upgrade took.
//
// State lives in a [`tokio::sync::watch`] channel plus one settings row, the
// same shape [`crate::update_check`] uses, so the GraphQL query and the
// subscription read one source and a restart does not lose the run that caused
// it.

use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use application_updater::fault::HelperFault;
use application_updater::helper_plan::{RebootRequiredOutcome, reboot_required_outcome};
use application_updater::installation::{
    EligibilityReason, InstallationAssessment, InstallationKind, ManagementOwner,
};
use application_updater::journal::ApplicationUpgradeJournal;
use application_updater::manifest::Tolerant;
use application_updater::pipeline::{
    DownloadProgress, FetchedUpgradeManifest, PortablePromotionFailure, PortableUpgradePaths,
    ProgressFuture, rename_path,
};
use jiff::{SignedDuration, Timestamp};
use semver::Version;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock, watch};
use tracing::{debug, warn};

use super::ApplicationUpgradePhase;
use super::error::{
    ApplicationUpgradeError, ApplicationUpgradeFailure, ApplicationUpgradeResult, UpgradeFault,
    UpgradeRefusal, map_fetch_error, map_updater_error, to_updater_error,
};
use super::manifest::{UpgradeArtifact, UpgradeManifest};
use super::product::{JOURNAL_SCHEMA, WEAVER_PRODUCT};
use crate::jobs::stored_word::StoredWord;
use crate::persistence::Database;
use crate::proxies::{Consumer, ProxyRuntime, with_routed_client};
use crate::update_check::{UpdateCheckService, release_tag_for_version};
use weaver_server_base::date_text;
use weaver_server_base::runtime::restart::RestartController;
use weaver_server_disk::store::{Disk, Location};

// The running version, as the manifest's `version` field spells it.
const WEAVER_VERSION: &str = env!("CARGO_PKG_VERSION");

// What the run of a failure with fixed words says; an installer log's location
// follows when the run recorded one.
const UNEXPECTED_BOOT_ERROR: &str = "upgrade did not boot the expected version; backups preserved";
const REBOOT_DID_NOT_INSTALL_ERROR: &str = "Windows restarted, but the upgrade it was waiting for did not install and the previous version is still running. Check the installer log, then try the upgrade again.";
const REBOOT_WAIT_EXPIRED_ERROR: &str = "The upgrade waited seven days for a Windows restart to finish installing it. Restart Windows to finish it, or try the upgrade again; the installer log says what is pending.";

// Why a run failed, and the words for it.
#[derive(Clone, Debug)]
struct RunFailure {
    cause: ApplicationUpgradeFailure,
    message: String,
}

impl RunFailure {
    fn other(message: impl Into<String>) -> Self {
        Self {
            cause: ApplicationUpgradeFailure::Other,
            message: message.into(),
        }
    }
}

impl From<ApplicationUpgradeError> for RunFailure {
    fn from(error: ApplicationUpgradeError) -> Self {
        Self {
            cause: (&error).into(),
            message: error.to_string(),
        }
    }
}

// Why a run stopped waiting for a Windows restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AbandonedReboot {
    // The restart happened and the previous build is still the one running:
    // the installer's pending file replacement never took.
    DidNotInstall,
    // `REBOOT_WAIT_LIMIT` passed without one that finished it.
    WaitExpired,
}

impl AbandonedReboot {
    const fn cause(self) -> ApplicationUpgradeFailure {
        match self {
            Self::DidNotInstall => ApplicationUpgradeFailure::RebootDidNotInstall,
            Self::WaitExpired => ApplicationUpgradeFailure::RebootWaitExpired,
        }
    }

    const fn message(self) -> &'static str {
        match self {
            Self::DidNotInstall => REBOOT_DID_NOT_INSTALL_ERROR,
            Self::WaitExpired => REBOOT_WAIT_EXPIRED_ERROR,
        }
    }
}

// Whether a later boot of the build a failed run named shows the upgrade took
// after all: what failed it was a verdict on a boot, not on the install.
const fn a_later_boot_can_complete(cause: ApplicationUpgradeFailure) -> bool {
    match cause {
        ApplicationUpgradeFailure::UnexpectedBoot
        | ApplicationUpgradeFailure::RebootDidNotInstall
        | ApplicationUpgradeFailure::RebootWaitExpired => true,
        ApplicationUpgradeFailure::ReleaseHostUnavailable | ApplicationUpgradeFailure::Other => {
            false
        }
    }
}

// How long a run may wait on a Windows restart before it stops blocking the
// next upgrade.
//
// The restart check reads the boot time from the system's uptime, and Fast
// Startup's shut-down-and-power-on is a resume, not a boot: it neither
// advances that boot time nor performs the file replacements the installer
// left pending. A user who only ever shuts down that way never satisfies the
// check, and without a bound the run would hold the upgrade surface shut
// indefinitely. Seven days is long past any reboot an operator meant to do
// soon, and failing the run only reopens admission: a later boot of the
// expected build still completes it.
const REBOOT_WAIT_LIMIT: SignedDuration = SignedDuration::from_hours(7 * 24);

// Settings key holding the JSON-encoded latest [`ApplicationUpgradeRun`].
const APPLICATION_UPGRADE_RUN_SETTING_KEY: &str = "application_upgrade_run";

// Where an upgrade keeps its working state, under the profile directory.
const UPGRADE_DIR_NAME: &str = "application-upgrade";

// Terminal state of an upgrade run.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplicationUpgradeRunStatus {
    Running,
    Completed,
    Failed,
}

impl ApplicationUpgradeRunStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    const fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

// One upgrade attempt, as the UI sees it and as it survives a restart.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct ApplicationUpgradeRun {
    pub run_id: String,
    pub status: ApplicationUpgradeRunStatus,
    // A phase a later version wrote is kept as the word it is.
    pub phase: Tolerant<ApplicationUpgradePhase>,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    // The version this run installs.
    pub target_version: String,
    // The release tag this run installs.
    pub target_tag: String,
    // The version the run started from, for the completion summary.
    pub from_version: String,
    pub error: Option<String>,
    // Why it failed, beside the words in `error`.
    #[serde(default)]
    pub failure: Option<StoredWord<ApplicationUpgradeFailure>>,
    pub started_at_epoch_ms: i64,
    pub completed_at_epoch_ms: Option<i64>,
    // Where the Windows installer wrote its verbose log for this run, once
    // one exists. Runs persisted before the field existed read back as none.
    #[serde(default)]
    pub installer_log_path: Option<String>,
}

impl ApplicationUpgradeRun {
    fn checking(run_id: String, request: &UpgradeJobRequest) -> Self {
        Self {
            run_id,
            status: ApplicationUpgradeRunStatus::Running,
            phase: Tolerant::Known(ApplicationUpgradePhase::Checking),
            downloaded_bytes: 0,
            total_bytes: 0,
            target_version: request.expected_version.clone(),
            target_tag: request.expected_tag.clone(),
            from_version: WEAVER_VERSION.to_string(),
            error: None,
            failure: None,
            started_at_epoch_ms: epoch_ms_now(),
            completed_at_epoch_ms: None,
            installer_log_path: None,
        }
    }

    // The run a journal describes, for a boot that finds one with no persisted
    // run to match it — an upgrade applied by a build that crashed before it
    // could write the row.
    fn from_journal(journal: &ApplicationUpgradeJournal) -> Self {
        Self {
            run_id: journal.run_id.clone(),
            status: ApplicationUpgradeRunStatus::Running,
            phase: journal.phase.clone(),
            downloaded_bytes: 0,
            total_bytes: 0,
            target_version: journal.expected_version.clone(),
            target_tag: journal.expected_tag.clone(),
            from_version: String::new(),
            error: None,
            failure: None,
            started_at_epoch_ms: journal
                .written_at
                .map_or_else(epoch_ms_now, date_text::unix_millis),
            completed_at_epoch_ms: None,
            installer_log_path: None,
        }
    }
}

// Everything the upgrade surface answers in one read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationUpgradeSnapshot {
    pub current_version: String,
    pub update_version: Option<String>,
    pub update_tag: Option<String>,
    pub update_available: bool,
    pub installation_kind: InstallationKind,
    pub management_owner: ManagementOwner,
    pub eligible: bool,
    pub eligibility_reason: EligibilityReason,
    // The run in flight, if one is.
    pub active_run: Option<ApplicationUpgradeRun>,
    // The newest run, in flight or finished.
    pub latest_run: Option<ApplicationUpgradeRun>,
}

// What the API asks for when the operator presses Install.
#[derive(Clone, Debug)]
pub struct ApplicationUpgradeStartRequest {
    pub expected_tag: String,
    pub expected_version: String,
}

// The admitted request, with the installation facts the pipeline needs.
#[derive(Clone, Debug)]
struct UpgradeJobRequest {
    expected_tag: String,
    expected_version: String,
    installation_kind: InstallationKind,
    // Tests and nonstandard hosts provide the startup evidence path directly.
    executable_path: Option<PathBuf>,
    // Whether the desktop wrapper owns and supervises this process. Read by the
    // Windows helper handoff, which is the only promotion that has to hand the
    // shutdown and relaunch to the wrapper.
    #[cfg_attr(not(windows), allow(dead_code))]
    tray_supervised: bool,
}

// The host-owned free-space admission check, injectable so tests can drive the
// insufficient-space path without filling a filesystem.
type UpgradeSpaceCheck = fn(&Path, u64) -> ApplicationUpgradeResult<()>;
// The rename primitive, injectable so tests can drive promotion and rollback
// failures.
type UpgradeRename = fn(&Path, &Path) -> std::io::Result<()>;

struct UpgradePipelineDependencies<'a> {
    client: &'a reqwest::Client,
    artifact_url_override: Option<&'a str>,
    ensure_available_space: UpgradeSpaceCheck,
    #[cfg_attr(windows, allow(dead_code))]
    rename: UpgradeRename,
}

#[derive(Clone)]
pub struct ApplicationUpgradeService {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    // The release checker is the only source of "what is available": an upgrade
    // may only install the release it has already found and published.
    update_check: UpdateCheckService,
    // Root of the upgrade's own working state, under the profile directory.
    root: PathBuf,
    // Startup classification. Captured once, at startup, from the real process.
    assessment: InstallationAssessment,
    // The running program file as startup evidence saw it.
    executable_path: Option<PathBuf>,
    // Carries the manifest and artifact fetches over Default outbound.
    proxies: Arc<ProxyRuntime>,
    state: watch::Sender<Option<ApplicationUpgradeRun>>,
    // Single-flight: held for the whole run, so a second start is refused
    // rather than queued.
    admission: Arc<Mutex<()>>,
    restart: RwLock<Option<RestartController>>,
    // The staged-bundle signature check. A seam so the promotion tests never
    // need a signing identity; the shipped build always runs `codesign`.
    bundle_signature_check: RwLock<Option<application_updater::macos_bundle::BundleSignatureCheck>>,
    // Monotonic suffix so two runs in the same millisecond cannot share an id.
    run_sequence: AtomicU64,
}

impl ApplicationUpgradeService {
    // The service a running server holds.
    //
    // `profile_dir` is the directory Weaver keeps its own state in; the upgrade
    // works entirely inside a subdirectory of it, so nothing it writes can
    // land beside the operator's downloads.
    pub fn new(
        db: Database,
        update_check: UpdateCheckService,
        profile_dir: &Path,
        assessment: InstallationAssessment,
        executable_path: Option<PathBuf>,
        proxies: Arc<ProxyRuntime>,
    ) -> Self {
        let persisted = load_persisted_run(&db);
        let (state, _rx) = watch::channel(persisted);
        Self {
            inner: Arc::new(Inner {
                db,
                update_check,
                root: profile_dir.join(UPGRADE_DIR_NAME),
                assessment,
                executable_path,
                proxies,
                state,
                admission: Arc::new(Mutex::new(())),
                restart: RwLock::new(None),
                bundle_signature_check: RwLock::new(None),
                run_sequence: AtomicU64::new(0),
            }),
        }
    }

    // Wire the serve loop's restart controller in.
    //
    // Separate from construction because the controller is built after the
    // schema that holds this service: the run needs it only at the very end.
    pub async fn set_restart_controller(&self, restart: RestartController) {
        *self.inner.restart.write().await = Some(restart);
    }

    // Replace the staged-bundle signature check. Tests only.
    pub async fn set_bundle_signature_check(
        &self,
        check: application_updater::macos_bundle::BundleSignatureCheck,
    ) {
        *self.inner.bundle_signature_check.write().await = Some(check);
    }

    // Everything the `applicationUpgradeStatus` query answers.
    pub fn snapshot(&self) -> ApplicationUpgradeSnapshot {
        let update = self.inner.update_check.status();
        let latest_run = self.inner.state.borrow().clone();
        let active_run = latest_run.clone().filter(|run| !run.status.is_terminal());
        ApplicationUpgradeSnapshot {
            current_version: WEAVER_VERSION.to_string(),
            update_tag: update
                .latest_version
                .as_deref()
                .map(release_tag_for_version),
            update_version: update.latest_version,
            update_available: update.update_available,
            installation_kind: self.inner.assessment.kind,
            management_owner: self.inner.assessment.owner,
            eligible: self.inner.assessment.eligible,
            eligibility_reason: self.inner.assessment.reason,
            active_run,
            latest_run,
        }
    }

    // Receiver seeded with the current run, so a new subscriber sees the state
    // immediately instead of waiting for the next transition.
    pub fn subscribe(&self) -> watch::Receiver<Option<ApplicationUpgradeRun>> {
        self.inner.state.subscribe()
    }

    // Admit and begin an upgrade. Returns the accepted run.
    //
    // Every refusal happens here, before anything is downloaded: an empty
    // field, a tag or version the release checker has not published, a version
    // that is not strictly newer than the running one, an installation this
    // build must not replace, and a run already in flight.
    pub async fn start(
        &self,
        request: ApplicationUpgradeStartRequest,
    ) -> ApplicationUpgradeResult<ApplicationUpgradeRun> {
        if request.expected_tag.trim().is_empty() {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::TagEmpty,
            ));
        }
        if request.expected_version.trim().is_empty() {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::VersionEmpty,
            ));
        }

        let update = self.inner.update_check.status();
        if !update.update_available {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::NothingAvailable,
            ));
        }
        let latest_version = update
            .latest_version
            .clone()
            .ok_or_else(|| ApplicationUpgradeError::Validation(UpgradeRefusal::NothingAvailable))?;
        if latest_version != request.expected_version {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::VersionMismatch,
            ));
        }
        if release_tag_for_version(&latest_version) != request.expected_tag {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::TagMismatch,
            ));
        }

        let expected_version = Version::parse(&request.expected_version).map_err(|error| {
            ApplicationUpgradeError::Validation(UpgradeRefusal::VersionNotSemver(error))
        })?;
        let running_version = Version::parse(WEAVER_VERSION).map_err(|error| {
            ApplicationUpgradeError::Repository(UpgradeFault::RunningVersion(error))
        })?;
        if expected_version <= running_version {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::NotNewer,
            ));
        }

        if !self.inner.assessment.eligible {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::NotSelfUpgrading(self.inner.assessment.reason),
            ));
        }
        if !eligible_installation_kind(self.inner.assessment.kind) {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::NotEligible,
            ));
        }

        // A run that survived a restart — one still waiting on a reboot, or
        // one rehydrated from its journal — holds no admission lock in this
        // process, so it is refused on its published state instead.
        let carried_over = self
            .inner
            .state
            .borrow()
            .as_ref()
            .filter(|run| !run.status.is_terminal())
            .map(|run| (run.run_id.clone(), run.phase.clone()));
        if let Some((run_id, phase)) = carried_over {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::RunCarriedOver {
                    run_id,
                    phase: phase.known().copied(),
                },
            ));
        }

        // Held for the whole run. A refusal here is the single-flight answer:
        // nothing is queued behind an upgrade.
        let guard = Arc::clone(&self.inner.admission)
            .try_lock_owned()
            .map_err(|_| ApplicationUpgradeError::Validation(UpgradeRefusal::AlreadyRunning))?;

        let request = UpgradeJobRequest {
            expected_tag: request.expected_tag,
            expected_version: request.expected_version,
            installation_kind: self.inner.assessment.kind,
            executable_path: self.inner.executable_path.clone(),
            tray_supervised: self.inner.assessment.tray_supervised,
        };
        let run = ApplicationUpgradeRun::checking(self.next_run_id(), &request);
        self.publish(run.clone());

        let service = self.clone();
        let started = run.clone();
        tokio::spawn(async move {
            service.run_upgrade(started, request, guard).await;
        });
        Ok(run)
    }

    async fn run_upgrade(
        &self,
        run: ApplicationUpgradeRun,
        request: UpgradeJobRequest,
        _admission: OwnedMutexGuard<()>,
    ) {
        if let Err(error) = self.execute(&run, &request).await {
            self.cleanup_staging();
            self.cleanup_bundle_staging(&request);
            self.fail_run(&run, error.into());
        }
    }

    async fn execute(
        &self,
        run: &ApplicationUpgradeRun,
        request: &UpgradeJobRequest,
    ) -> ApplicationUpgradeResult<()> {
        // The route's bridge lives until the run is done with the client.
        with_routed_client(
            &self.inner.proxies,
            Consumer::Outbound,
            "Upgrade",
            upgrade_http_client,
            |client| async move {
                // v2 first, v1 only when the v2 asset is absent for this tag.
                // Every other v2 failure is fatal, because a client that
                // downgrades on failure hands an attacker a downgrade oracle.
                let fetched = fetch_upgrade_manifest(&client, &request.expected_tag).await?;
                debug!(
                    run_id = %run.run_id,
                    tag = %request.expected_tag,
                    generation = ?fetched.generation,
                    "resolved upgrade manifest generation"
                );
                self.run_pipeline_with_dependencies(
                    run,
                    request,
                    &fetched.manifest,
                    UpgradePipelineDependencies {
                        client: &client,
                        artifact_url_override: None,
                        ensure_available_space,
                        rename: rename_path,
                    },
                )
                .await
            },
        )
        .await
        .map_err(|failure| ApplicationUpgradeError::Repository(UpgradeFault::Fetch(failure)))?
    }

    async fn run_pipeline_with_dependencies(
        &self,
        run: &ApplicationUpgradeRun,
        request: &UpgradeJobRequest,
        manifest: &UpgradeManifest,
        dependencies: UpgradePipelineDependencies<'_>,
    ) -> ApplicationUpgradeResult<()> {
        if manifest.tag != request.expected_tag {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::ManifestTag,
            ));
        }
        if manifest.version != request.expected_version {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::ManifestVersion,
            ));
        }
        let artifact = select_artifact(manifest, request.installation_kind)?.clone();

        self.advance(run, ApplicationUpgradePhase::Downloading, 0, artifact.size);
        // A bundle is promoted by renaming it inside its own parent directory,
        // so its replacement has to be staged on the same filesystem. Every
        // other installation kind stages under the profile directory.
        let bundle_paths = if request.installation_kind == InstallationKind::MacosAppBundle {
            Some(macos_bundle_upgrade_paths(
                request.installation_kind,
                request.executable_path.as_deref(),
                WEAVER_VERSION,
                &request.expected_version,
            )?)
        } else {
            None
        };
        let staging_dir = bundle_paths
            .as_ref()
            .map_or_else(|| self.staging_dir(), |paths| paths.staging_dir.clone());
        recreate_staging_dir(&staging_dir)?;
        (dependencies.ensure_available_space)(&staging_dir, staging_space_requirement(&artifact))?;
        let download_path = staging_dir.join("artifact");
        let mut progress = RunDownloadProgress { service: self, run };
        download_artifact(
            dependencies.client,
            &artifact,
            dependencies.artifact_url_override,
            &download_path,
            &mut progress,
        )
        .await?;

        self.advance(
            run,
            ApplicationUpgradePhase::Verifying,
            artifact.size,
            artifact.size,
        );
        verify_artifact_hash(&download_path, &artifact)?;
        validate_archive_members(&download_path, &artifact)?;

        self.advance(
            run,
            ApplicationUpgradePhase::Staging,
            artifact.size,
            artifact.size,
        );
        let extracted_dir = staging_dir.join("extracted");
        extract_archive(&download_path, &artifact, &extracted_dir)?;

        self.advance(
            run,
            ApplicationUpgradePhase::Applying,
            artifact.size,
            artifact.size,
        );
        #[cfg(windows)]
        {
            return self
                .handoff_windows_upgrade(run, request, &artifact, &extracted_dir, &download_path)
                .await;
        }

        #[cfg(not(windows))]
        if let Some(bundle_paths) = bundle_paths {
            return self
                .promote_macos_bundle_upgrade(run, request, &artifact, &bundle_paths, &dependencies)
                .await;
        }

        #[cfg(not(windows))]
        {
            let paths = portable_upgrade_paths(request, WEAVER_VERSION)?;
            let journal_path = self.journal_path();
            let journal = ApplicationUpgradeJournal {
                schema: JOURNAL_SCHEMA.to_string(),
                run_id: run.run_id.clone(),
                expected_version: request.expected_version.clone(),
                expected_tag: request.expected_tag.clone(),
                executable_path: paths.executable_path.clone(),
                backup_path: paths.backup_path.clone(),
                backup_paths: vec![paths.backup_path.clone()],
                phase: Tolerant::Known(ApplicationUpgradePhase::Restarting),
                helper_error: None,
                written_at: Some(Timestamp::now()),
                macos_bundle_upgrade: false,
                staging_dir: None,
            };
            // Durable before the binary moves: a crash in between must never
            // leave a promoted executable the next boot has no record of.
            write_journal(&journal_path, &journal)?;
            if let Err(failure) = apply_portable_upgrade(
                &extracted_dir,
                &artifact,
                &paths,
                &request.expected_version,
                dependencies.ensure_available_space,
                dependencies.rename,
            ) {
                let (error, restored) = failure.into_parts();
                let error = map_updater_error(error);
                if restored {
                    if let Err(cleanup_error) = remove_file_if_exists(&journal_path) {
                        warn!(
                            error = %cleanup_error,
                            "failed to remove the application upgrade journal after a restored promotion failure"
                        );
                    }
                } else {
                    tracing::error!(
                        journal_path = %journal_path.display(),
                        backup_path = %paths.backup_path.display(),
                        "portable application upgrade could not restore the previous executable; preserving recovery journal"
                    );
                }
                return Err(error);
            }

            self.advance(
                run,
                ApplicationUpgradePhase::Restarting,
                artifact.size,
                artifact.size,
            );
            let restart = match self.restart_controller().await {
                Ok(restart) => restart,
                Err(error) => {
                    return Err(roll_back_portable_promotion(
                        &paths,
                        &journal_path,
                        dependencies.rename,
                        error,
                    ));
                }
            };
            restart.request_restart();
            Ok(())
        }
    }

    // Swap a freshly extracted `Weaver.app` over the installed one.
    //
    // What is left by the time this runs is the part that must not be got
    // wrong: prove the staged bundle would actually launch, write the durable
    // journal before anything moves, promote by two renames inside one
    // directory, and put the previous bundle back on any failure.
    //
    // The relaunch is the wrapper's, not this process's: the executable this
    // server runs from has just been replaced, so re-executing it is not an
    // option.
    #[cfg(not(windows))]
    async fn promote_macos_bundle_upgrade(
        &self,
        run: &ApplicationUpgradeRun,
        request: &UpgradeJobRequest,
        artifact: &UpgradeArtifact,
        paths: &application_updater::macos_bundle::MacosBundleUpgradePaths,
        dependencies: &UpgradePipelineDependencies<'_>,
    ) -> ApplicationUpgradeResult<()> {
        let journal_path = self.journal_path();
        let journal = ApplicationUpgradeJournal {
            schema: JOURNAL_SCHEMA.to_string(),
            run_id: run.run_id.clone(),
            expected_version: request.expected_version.clone(),
            expected_tag: request.expected_tag.clone(),
            executable_path: paths.bundle_path.clone(),
            backup_path: paths.backup_path.clone(),
            backup_paths: vec![paths.backup_path.clone()],
            phase: Tolerant::Known(ApplicationUpgradePhase::Restarting),
            helper_error: None,
            written_at: Some(Timestamp::now()),
            macos_bundle_upgrade: true,
            staging_dir: Some(paths.staging_dir.clone()),
        };
        // Durable before anything moves: a crash between the renames must leave
        // the next boot a record of both the bundle and its backup.
        write_journal(&journal_path, &journal)?;

        if let Err(failure) = apply_macos_bundle_upgrade(
            paths,
            self.bundle_signature_check().await,
            dependencies.rename,
        ) {
            let (error, restored) = failure.into_parts();
            let error = map_updater_error(error);
            if restored {
                if let Err(cleanup_error) = remove_file_if_exists(&journal_path) {
                    warn!(
                        error = %cleanup_error,
                        "failed to remove the application upgrade journal after a restored bundle promotion failure"
                    );
                }
            } else {
                tracing::error!(
                    journal_path = %journal_path.display(),
                    backup_path = %paths.backup_path.display(),
                    "application bundle upgrade could not restore the previous bundle; preserving recovery journal"
                );
            }
            return Err(error);
        }

        self.advance(
            run,
            ApplicationUpgradePhase::Restarting,
            artifact.size,
            artifact.size,
        );
        let restart = match self.restart_controller().await {
            Ok(restart) => restart,
            Err(error) => {
                return Err(roll_back_macos_bundle_promotion(
                    paths,
                    &journal_path,
                    dependencies.rename,
                    error,
                ));
            }
        };
        restart.request_bundle_relaunch();
        Ok(())
    }

    #[cfg(windows)]
    async fn handoff_windows_upgrade(
        &self,
        run: &ApplicationUpgradeRun,
        request: &UpgradeJobRequest,
        artifact: &UpgradeArtifact,
        extracted_dir: &Path,
        msi_path: &Path,
    ) -> ApplicationUpgradeResult<()> {
        use application_updater::windows_handoff::WindowsUpgradeHandoffInput;

        let executable_path = request
            .executable_path
            .clone()
            .or_else(|| std::env::current_exe().ok())
            .ok_or_else(|| ApplicationUpgradeError::Repository(UpgradeFault::NoExecutablePath))?;
        let install_dir = executable_path
            .parent()
            .map(PathBuf::from)
            .ok_or_else(|| ApplicationUpgradeError::Validation(UpgradeRefusal::NoInstallFolder))?;
        let direct_relaunch_args = std::env::args_os()
            .skip(1)
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        let direct_relaunch_cwd = std::env::current_dir().unwrap_or_else(|_| install_dir.clone());
        let handoff = build_windows_upgrade_handoff(WindowsUpgradeHandoffInput {
            run_id: &run.run_id,
            expected_version: &request.expected_version,
            expected_tag: &request.expected_tag,
            installation_kind: request.installation_kind,
            tray_supervised: request.tray_supervised,
            executable_path: &executable_path,
            install_dir: &install_dir,
            backend_process_id: std::process::id(),
            artifact: Some(artifact),
            extracted_dir: Some(extracted_dir),
            msi_path: Some(msi_path),
            journal_path: self.journal_path(),
            direct_relaunch_args: &direct_relaunch_args,
            direct_relaunch_cwd: &direct_relaunch_cwd,
            current_version: WEAVER_VERSION,
            written_at: Timestamp::now(),
        })?;
        if let Some(existing_backup) = handoff.journal.backup_paths.iter().find(|path| {
            Disk::local()
                .exists_blocking(&Location::local(*path))
                .unwrap_or(false)
        }) {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::BackupExists(existing_backup.to_path_buf()),
            ));
        }
        write_journal(&handoff.plan.journal_path, &handoff.journal)?;
        self.advance(run, handoff.progress_phase, artifact.size, artifact.size);
        let helper_dir = self.helper_dir();
        let plan_path = helper_dir.join("plan.json");
        let helper_path = helper_dir.join(WEAVER_PRODUCT.windows_helper_executable);
        write_helper_plan(&plan_path, &handoff.plan)?;
        copy_and_spawn_windows_upgrade_helper(&helper_path, &plan_path)?;
        // The helper is detached and waiting for this process to release its own
        // executable; it starts the new build itself.
        self.restart_controller().await?.request_exit();
        Ok(())
    }

    // -- run state ----------------------------------------------------------

    fn next_run_id(&self) -> String {
        let sequence = self.inner.run_sequence.fetch_add(1, Ordering::SeqCst);
        format!("upgrade-{}-{sequence}", epoch_ms_now())
    }

    // Publish a phase transition and persist it.
    fn advance(
        &self,
        run: &ApplicationUpgradeRun,
        phase: ApplicationUpgradePhase,
        downloaded_bytes: u64,
        total_bytes: u64,
    ) {
        let mut next = run.clone();
        next.phase = Tolerant::Known(phase);
        next.downloaded_bytes = downloaded_bytes;
        next.total_bytes = total_bytes;
        self.publish(next);
    }

    // Publish download byte counts without a settings write.
    //
    // Progress arrives per chunk; a settings row written that often would cost
    // far more than the number is worth. Phase transitions are what persist.
    fn report_download_progress(
        &self,
        run: &ApplicationUpgradeRun,
        downloaded_bytes: u64,
        total_bytes: u64,
    ) {
        let mut next = run.clone();
        next.phase = Tolerant::Known(ApplicationUpgradePhase::Downloading);
        next.downloaded_bytes = downloaded_bytes;
        next.total_bytes = total_bytes;
        self.inner.state.send_replace(Some(next));
    }

    fn fail_run(&self, run: &ApplicationUpgradeRun, failure: RunFailure) {
        // Fail from the latest published state of this run, not the snapshot
        // the caller started with: that one still says `checking`, and the
        // failure has to name the phase and byte counts it actually reached.
        let mut next = self
            .inner
            .state
            .borrow()
            .as_ref()
            .filter(|current| current.run_id == run.run_id)
            .cloned()
            .unwrap_or_else(|| run.clone());
        next.status = ApplicationUpgradeRunStatus::Failed;
        next.error = Some(failure.message);
        next.failure = Some(failure.cause.into());
        next.completed_at_epoch_ms = Some(epoch_ms_now());
        self.publish(next);
    }

    fn publish(&self, run: ApplicationUpgradeRun) {
        self.inner.state.send_replace(Some(run.clone()));
        self.persist(&run);
    }

    fn persist(&self, run: &ApplicationUpgradeRun) {
        let Ok(encoded) = weaver_json::to_string(run) else {
            return;
        };
        // Best-effort: a settings-write failure must not abandon an upgrade that
        // is otherwise proceeding.
        if let Err(error) = self
            .inner
            .db
            .set_setting(APPLICATION_UPGRADE_RUN_SETTING_KEY, &encoded)
        {
            warn!(error = %error, "failed to persist application upgrade run state");
        }
    }

    async fn restart_controller(&self) -> ApplicationUpgradeResult<RestartController> {
        self.inner
            .restart
            .read()
            .await
            .clone()
            .ok_or_else(|| ApplicationUpgradeError::Repository(UpgradeFault::NoRestartController))
    }

    #[cfg(not(windows))]
    async fn bundle_signature_check(
        &self,
    ) -> application_updater::macos_bundle::BundleSignatureCheck {
        self.inner
            .bundle_signature_check
            .read()
            .await
            .unwrap_or(application_updater::macos_bundle::verify_bundle_signature)
    }

    // -- directories --------------------------------------------------------

    fn staging_dir(&self) -> PathBuf {
        self.inner.root.join("staging")
    }

    fn helper_dir(&self) -> PathBuf {
        self.inner.root.join("helper")
    }

    fn journal_path(&self) -> PathBuf {
        self.inner.root.join("journal.json")
    }

    fn cleanup_staging(&self) {
        if let Err(error) = remove_dir_if_exists(&self.staging_dir()) {
            warn!(error = %error, "failed to clean the application upgrade staging directory");
        }
    }

    // A bundle upgrade stages beside the installed bundle rather than under
    // the profile directory, so a failure before promotion would otherwise
    // leave a full staged copy next to the application. Once promotion has
    // begun the backup exists, the path computation refuses, and the journal
    // owns whatever is left.
    fn cleanup_bundle_staging(&self, request: &UpgradeJobRequest) {
        if request.installation_kind != InstallationKind::MacosAppBundle {
            return;
        }
        let Ok(paths) = macos_bundle_upgrade_paths(
            request.installation_kind,
            request.executable_path.as_deref(),
            WEAVER_VERSION,
            &request.expected_version,
        ) else {
            return;
        };
        if let Err(error) = remove_upgrade_owned_directory(&paths.staging_dir) {
            warn!(
                error = %error,
                path = %paths.staging_dir.display(),
                "failed to clean the staged application bundle"
            );
        }
    }

    // Fail a run this process inherited as `running` but has no journal for.
    //
    // Such a run never reached promotion: the process it ran in went away
    // while it was still downloading, verifying or staging, and nothing was
    // replaced. Left alone it would sit in the UI as running forever and,
    // through [`Self::start`], refuse every later attempt.
    fn fail_interrupted_run(&self, journaled_run_id: Option<&str>) {
        let interrupted = self.inner.state.borrow().clone().filter(|run| {
            !run.status.is_terminal() && journaled_run_id != Some(run.run_id.as_str())
        });
        let Some(run) = interrupted else {
            return;
        };
        warn!(
            run_id = %run.run_id,
            phase = run.phase.as_str(),
            "application upgrade was interrupted by a restart before it was applied"
        );
        self.fail_run(
            &run,
            RunFailure::other("the upgrade was interrupted by a restart before it was applied"),
        );
        self.cleanup_staging();
    }

    // -- journal recovery ---------------------------------------------------

    // Finalize the journal an upgrade wrote before it restarted this process.
    //
    // Returns the run ids that must stay running because an operating-system
    // reboot is still outstanding. Called once, early in startup, before the
    // upgrade surface can accept anything new.
    pub fn finalize_journal(&self) -> ApplicationUpgradeResult<Vec<String>> {
        let awaiting = self.finalize_journal_with_boot_time(super::operating_system_boot_time())?;
        if let Some(journal) = load_journal(&self.journal_path())?
            && awaiting.contains(&journal.run_id)
            && let Some(written_at) = journal.written_at
        {
            let waited = Timestamp::now().duration_since(written_at);
            let remaining = REBOOT_WAIT_LIMIT
                .saturating_sub(waited)
                .try_into()
                .unwrap_or_default();
            self.schedule_reboot_wait_expiry(journal, remaining);
        }
        Ok(awaiting)
    }

    fn schedule_reboot_wait_expiry(
        &self,
        journal: ApplicationUpgradeJournal,
        remaining: std::time::Duration,
    ) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        let deadline = tokio::time::Instant::now() + remaining;
        tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let _guard = service.inner.admission.lock().await;
            let still_waiting = service.inner.state.borrow().as_ref().is_some_and(|run| {
                run.run_id == journal.run_id
                    && !run.status.is_terminal()
                    && run.phase.known() == Some(&ApplicationUpgradePhase::RebootRequired)
            });
            if still_waiting {
                service.fail_abandoned_reboot_wait(&journal, AbandonedReboot::WaitExpired);
            }
        })
    }

    // [`Self::finalize_journal`] with an injectable operating-system boot time.
    // Windows hosts supply this from `GetTickCount64`; tests inject a fixed value.
    pub fn finalize_journal_with_boot_time(
        &self,
        boot_time: Option<Timestamp>,
    ) -> ApplicationUpgradeResult<Vec<String>> {
        self.finalize_journal_at(boot_time, Timestamp::now())
    }

    // [`Self::finalize_journal_with_boot_time`] with an injectable clock, so
    // the reboot wait's time bound can be tested without waiting it out.
    fn finalize_journal_at(
        &self,
        boot_time: Option<Timestamp>,
        now: Timestamp,
    ) -> ApplicationUpgradeResult<Vec<String>> {
        let journal_path = self.journal_path();
        let Some(journal) = load_journal(&journal_path)? else {
            self.fail_interrupted_run(None);
            self.complete_run_failed_by_the_wrong_boot();
            return Ok(Vec::new());
        };
        self.fail_interrupted_run(Some(&journal.run_id));
        if journal.schema != JOURNAL_SCHEMA {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::JournalSchema(journal.schema),
            ));
        }
        let current_executable = std::env::current_exe().map_err(|error| {
            ApplicationUpgradeError::Repository(UpgradeFault::Executable(error))
        })?;
        let expected_version_booted = WEAVER_VERSION == journal.expected_version;
        // A replaced application bundle journals the bundle itself, because the
        // bundle is what was renamed; the process that boots afterwards runs the
        // binary inside it, so the comparison is against the running binary's
        // own bundle. Canonicalized either way, or a symlinked layout looks like
        // a boot of the wrong binary.
        let booted_path = if journal.macos_bundle_upgrade {
            application_updater::installation::macos_app_bundle_path(&current_executable)
                .map(Path::to_path_buf)
                .unwrap_or(current_executable)
        } else {
            current_executable
        };
        let expected_executable_booted =
            canonical_path(&booted_path) == canonical_path(&journal.executable_path);

        let phase = journal.phase.known().copied();
        if phase == Some(ApplicationUpgradePhase::RebootRequired) {
            let outcome = reboot_required_outcome(
                journal.written_at,
                boot_time,
                expected_version_booted,
                expected_executable_booted,
            );
            if outcome == RebootRequiredOutcome::Complete {
                self.complete_journal_run(&journal, &journal_path)?;
                return Ok(Vec::new());
            }
            if let Some(why) = abandoned_reboot_wait(outcome, journal.written_at, now) {
                self.fail_abandoned_reboot_wait(&journal, why);
                return Ok(Vec::new());
            }
            // The run stays running until the operator reboots, and the
            // in-memory state is rehydrated so a second upgrade cannot start
            // behind the pending one.
            self.rehydrate_running_run(&journal);
            return Ok(vec![journal.run_id]);
        }

        if let Some(error) = journal.helper_error.clone() {
            self.finish_journal_run(&journal, Some(RunFailure::other(error)));
            remove_file_if_exists(&journal_path)?;
            remove_dir_if_exists(&self.staging_dir())?;
            remove_dir_if_exists(&self.helper_dir())?;
            return Ok(Vec::new());
        }

        if phase != Some(ApplicationUpgradePhase::Restarting) {
            return Err(ApplicationUpgradeError::Validation(
                UpgradeRefusal::JournalPhase(journal.phase),
            ));
        }

        if expected_version_booted && expected_executable_booted {
            self.complete_journal_run(&journal, &journal_path)?;
            return Ok(Vec::new());
        }

        self.finish_journal_run(
            &journal,
            Some(RunFailure {
                cause: ApplicationUpgradeFailure::UnexpectedBoot,
                message: UNEXPECTED_BOOT_ERROR.to_string(),
            }),
        );
        Ok(Vec::new())
    }

    // Complete the latest run when all that failed it was a boot of the wrong
    // build, its journal is gone, and this build is the one it was installing
    // or a later one.
    //
    // The build that was started after the wrong boot removed the journal
    // and the backup and left the run failed, so there is nothing left to
    // judge the run by but the version that is running.
    fn complete_run_failed_by_the_wrong_boot(&self) {
        let Some(mut run) = self.inner.state.borrow().clone().filter(|run| {
            run.status == ApplicationUpgradeRunStatus::Failed
                && run.failure.as_ref().and_then(StoredWord::known)
                    == Some(ApplicationUpgradeFailure::UnexpectedBoot)
        }) else {
            return;
        };
        let installed = match (
            Version::parse(WEAVER_VERSION),
            Version::parse(&run.target_version),
        ) {
            (Ok(running), Ok(target)) => running >= target,
            _ => WEAVER_VERSION == run.target_version,
        };
        if !installed {
            return;
        }
        tracing::info!(
            run_id = %run.run_id,
            target_version = %run.target_version,
            "application upgrade had installed its build; the restart after it started the previous one"
        );
        run.status = ApplicationUpgradeRunStatus::Completed;
        run.error = None;
        run.failure = None;
        run.completed_at_epoch_ms = Some(epoch_ms_now());
        self.publish(run);
    }

    // Fail a run that will never be finished by the reboot it is waiting on,
    // so it stops holding the upgrade surface shut.
    //
    // Nothing is removed: the journal stays, so a later boot of the build it
    // named still completes the run, and whatever the installer left behind
    // stays for the operator to look at. A journal left over from an older
    // run than the one now published is not allowed to replace it.
    fn fail_abandoned_reboot_wait(
        &self,
        journal: &ApplicationUpgradeJournal,
        why: AbandonedReboot,
    ) {
        let superseded = self
            .inner
            .state
            .borrow()
            .as_ref()
            .is_some_and(|run| run.run_id != journal.run_id);
        if superseded {
            return;
        }
        warn!(
            run_id = %journal.run_id,
            expected_version = %journal.expected_version,
            running_version = WEAVER_VERSION,
            "application upgrade can no longer be finished by the Windows restart it was waiting for"
        );
        let message = match self.installer_log_path(&journal.run_id) {
            Some(log_path) => format!("{} Installer log: {log_path}", why.message()),
            None => why.message().to_string(),
        };
        let cause = why.cause();
        self.finish_journal_run(journal, Some(RunFailure { cause, message }));
    }

    // The verbose log the Windows installer wrote for `run_id`, if it wrote
    // one. The helper derives the same path from the run id, so neither the
    // plan nor the journal carries it; only an MSI install creates the file.
    fn installer_log_path(&self, run_id: &str) -> Option<String> {
        application_updater::msi_log_path_beside_journal(&self.journal_path(), run_id)
            .filter(|path| {
                Disk::local()
                    .stat_blocking(&Location::local(path))
                    .is_ok_and(|stat| stat.is_plain_file())
            })
            .map(|path| path.display().to_string())
    }

    fn complete_journal_run(
        &self,
        journal: &ApplicationUpgradeJournal,
        journal_path: &Path,
    ) -> ApplicationUpgradeResult<()> {
        self.finish_journal_run(journal, None);
        // A replaced application bundle's backup is a directory beside the
        // installed bundle rather than a file under the profile directory, so it
        // goes through the guarded helper that refuses any name the upgrade does
        // not own.
        if journal.macos_bundle_upgrade {
            remove_upgrade_owned_directory(&journal.backup_path)?;
            for backup_path in &journal.backup_paths {
                remove_upgrade_owned_directory(backup_path)?;
            }
            if let Some(staging_dir) = journal.staging_dir.as_deref() {
                remove_upgrade_owned_directory(staging_dir)?;
            }
        } else {
            remove_file_if_exists(&journal.backup_path)?;
            for backup_path in &journal.backup_paths {
                remove_file_if_exists(backup_path)?;
            }
        }
        remove_file_if_exists(journal_path)?;
        remove_dir_if_exists(&self.staging_dir())?;
        remove_dir_if_exists(&self.helper_dir())?;
        Ok(())
    }

    // Write the journal's outcome onto the persisted run: what it failed of,
    // or none when it is complete.
    //
    // A run that already reached a terminal status was finalized by the
    // pipeline itself; re-finalizing would rewrite its outcome.
    fn finish_journal_run(&self, journal: &ApplicationUpgradeJournal, failure: Option<RunFailure>) {
        let status = match failure {
            Some(_) => ApplicationUpgradeRunStatus::Failed,
            None => ApplicationUpgradeRunStatus::Completed,
        };
        let mut run = self
            .inner
            .state
            .borrow()
            .clone()
            .filter(|run| run.run_id == journal.run_id)
            .unwrap_or_else(|| ApplicationUpgradeRun::from_journal(journal));
        // A boot of the wrong build is a verdict on that boot, and the journal
        // and backup were kept for it. A later boot of the build the journal
        // named is the upgrade having taken after all: the restart started
        // the previous build, and the next start found the new one. A run
        // given up on while it waited for a Windows restart is the same: the
        // restart that finally came installed it.
        let booted_after_all = status == ApplicationUpgradeRunStatus::Completed
            && run.status == ApplicationUpgradeRunStatus::Failed
            && run
                .failure
                .as_ref()
                .and_then(StoredWord::known)
                .is_some_and(a_later_boot_can_complete);
        if run.status.is_terminal() && !booted_after_all {
            tracing::info!(
                run_id = %run.run_id,
                status = run.status.as_str(),
                "skipping journal finalization for an already finished application upgrade"
            );
            return;
        }
        run.status = status;
        run.phase = journal.phase.clone();
        let (error, cause) = failure.map(|why| (why.message, why.cause)).unzip();
        run.error = error;
        run.failure = cause.map(StoredWord::from);
        run.completed_at_epoch_ms = Some(epoch_ms_now());
        run.installer_log_path = self
            .installer_log_path(&journal.run_id)
            .or(run.installer_log_path);
        self.publish(run);
    }

    // Put a run that survived the restart back into the published state.
    fn rehydrate_running_run(&self, journal: &ApplicationUpgradeJournal) {
        if self
            .inner
            .state
            .borrow()
            .as_ref()
            .is_some_and(|run| run.run_id == journal.run_id && !run.status.is_terminal())
        {
            return;
        }
        let mut run = ApplicationUpgradeRun::from_journal(journal);
        run.installer_log_path = self.installer_log_path(&journal.run_id);
        self.publish(run);
    }
}

// Which layouts this build replaces in place.
fn eligible_installation_kind(kind: InstallationKind) -> bool {
    matches!(
        kind,
        InstallationKind::Portable | InstallationKind::DirectMsi | InstallationKind::MacosAppBundle
    )
}

// Reports download progress into the published run.
struct RunDownloadProgress<'a> {
    service: &'a ApplicationUpgradeService,
    run: &'a ApplicationUpgradeRun,
}

impl DownloadProgress for RunDownloadProgress<'_> {
    fn report(&mut self, downloaded_bytes: u64, total_bytes: u64) -> ProgressFuture<'_> {
        Box::pin(async move {
            self.service
                .report_download_progress(self.run, downloaded_bytes, total_bytes);
            Ok(())
        })
    }
}

fn load_persisted_run(db: &Database) -> Option<ApplicationUpgradeRun> {
    match db.get_setting(APPLICATION_UPGRADE_RUN_SETTING_KEY) {
        Ok(Some(raw)) => match weaver_json::from_str(&raw) {
            Ok(run) => Some(run),
            Err(error) => {
                warn!(error = %error, "ignoring unreadable persisted application upgrade run");
                None
            }
        },
        Ok(None) => None,
        Err(error) => {
            warn!(error = %error, "failed to read the persisted application upgrade run");
            None
        }
    }
}

fn epoch_ms_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// ---------------------------------------------------------------------------
// Adapters onto the shared application-upgrade core.
//
// Each of these binds one shared operation to Weaver's product identity and
// maps the shared error onto `ApplicationUpgradeError`. The messages, checks and
// ordering are the shared core's.
// ---------------------------------------------------------------------------

// The shared core's upgrade client settings, as a builder the route can
// carry.
fn upgrade_http_client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::limited(5))
        .connect_timeout(std::time::Duration::from_secs(30))
        .timeout(WEAVER_PRODUCT.http_operation_timeout)
}

// Fetch, verify and validate this release's manifest, preferring v2.
//
// The generation choice, the 404-only fallback and the refusal to downgrade on
// any other v2 failure all live in the shared core: none of it is
// Weaver-specific.
async fn fetch_upgrade_manifest(
    client: &reqwest::Client,
    release_tag: &str,
) -> ApplicationUpgradeResult<FetchedUpgradeManifest> {
    application_updater::pipeline::fetch_upgrade_manifest(&WEAVER_PRODUCT, client, release_tag)
        .await
        .map_err(map_fetch_error)
}

fn select_artifact(
    manifest: &UpgradeManifest,
    installation_kind: InstallationKind,
) -> ApplicationUpgradeResult<&UpgradeArtifact> {
    application_updater::pipeline::select_artifact(manifest, installation_kind)
        .map_err(map_updater_error)
}

async fn download_artifact(
    client: &reqwest::Client,
    artifact: &UpgradeArtifact,
    artifact_url_override: Option<&str>,
    destination: &Path,
    progress: &mut dyn DownloadProgress,
) -> ApplicationUpgradeResult<()> {
    application_updater::pipeline::download_artifact(
        client,
        artifact,
        artifact_url_override,
        destination,
        progress,
    )
    .await
    .map_err(map_fetch_error)
}

fn verify_artifact_hash(path: &Path, artifact: &UpgradeArtifact) -> ApplicationUpgradeResult<()> {
    application_updater::pipeline::verify_artifact_hash(path, artifact).map_err(map_updater_error)
}

fn validate_archive_members(
    path: &Path,
    artifact: &UpgradeArtifact,
) -> ApplicationUpgradeResult<()> {
    application_updater::pipeline::validate_archive_members(path, artifact)
        .map_err(map_updater_error)
}

fn extract_archive(
    path: &Path,
    artifact: &UpgradeArtifact,
    destination: &Path,
) -> ApplicationUpgradeResult<()> {
    application_updater::pipeline::extract_archive(path, artifact, destination)
        .map_err(map_updater_error)
}

#[cfg_attr(windows, allow(dead_code))]
fn portable_upgrade_paths(
    request: &UpgradeJobRequest,
    current_version: &str,
) -> ApplicationUpgradeResult<PortableUpgradePaths> {
    application_updater::pipeline::portable_upgrade_paths(
        request.installation_kind,
        request.executable_path.as_deref(),
        current_version,
    )
    .map_err(map_updater_error)
}

#[cfg_attr(windows, allow(dead_code))]
fn apply_portable_upgrade(
    extracted_dir: &Path,
    artifact: &UpgradeArtifact,
    paths: &PortableUpgradePaths,
    expected_version: &str,
    ensure_available_space: UpgradeSpaceCheck,
    rename: UpgradeRename,
) -> Result<(), PortablePromotionFailure> {
    application_updater::pipeline::apply_portable_upgrade(
        &WEAVER_PRODUCT,
        extracted_dir,
        artifact,
        paths,
        expected_version,
        |path, required_bytes| {
            ensure_available_space(path, required_bytes).map_err(to_updater_error)
        },
        rename,
    )
}

#[cfg(not(windows))]
fn roll_back_portable_promotion(
    paths: &PortableUpgradePaths,
    journal_path: &Path,
    rename: UpgradeRename,
    error: ApplicationUpgradeError,
) -> ApplicationUpgradeError {
    map_updater_error(application_updater::pipeline::roll_back_portable_promotion(
        paths,
        journal_path,
        rename,
        to_updater_error(error),
    ))
}

// Remove a directory this upgrade owns, by the shared crate's name guard.
fn remove_upgrade_owned_directory(path: &Path) -> ApplicationUpgradeResult<()> {
    application_updater::macos_bundle::remove_upgrade_owned_directory(&WEAVER_PRODUCT, path)
        .map_err(map_updater_error)
}

#[cfg_attr(windows, allow(dead_code))]
fn macos_bundle_upgrade_paths(
    installation_kind: InstallationKind,
    executable_path: Option<&Path>,
    current_version: &str,
    expected_version: &str,
) -> ApplicationUpgradeResult<application_updater::macos_bundle::MacosBundleUpgradePaths> {
    application_updater::macos_bundle::macos_bundle_upgrade_paths(
        &WEAVER_PRODUCT,
        installation_kind,
        executable_path,
        current_version,
        expected_version,
    )
    .map_err(map_updater_error)
}

#[cfg(not(windows))]
fn apply_macos_bundle_upgrade(
    paths: &application_updater::macos_bundle::MacosBundleUpgradePaths,
    verify_signature: application_updater::macos_bundle::BundleSignatureCheck,
    rename: UpgradeRename,
) -> Result<(), application_updater::macos_bundle::BundlePromotionFailure> {
    application_updater::macos_bundle::apply_macos_bundle_upgrade(paths, verify_signature, rename)
}

#[cfg(not(windows))]
fn roll_back_macos_bundle_promotion(
    paths: &application_updater::macos_bundle::MacosBundleUpgradePaths,
    journal_path: &Path,
    rename: UpgradeRename,
    error: ApplicationUpgradeError,
) -> ApplicationUpgradeError {
    map_updater_error(
        application_updater::macos_bundle::roll_back_macos_bundle_promotion(
            paths,
            journal_path,
            rename,
            to_updater_error(error),
        ),
    )
}

#[cfg(windows)]
fn build_windows_upgrade_handoff(
    input: application_updater::windows_handoff::WindowsUpgradeHandoffInput<'_>,
) -> ApplicationUpgradeResult<application_updater::windows_handoff::WindowsUpgradeHandoff> {
    application_updater::windows_handoff::build_windows_upgrade_handoff(&WEAVER_PRODUCT, input)
        .map_err(map_updater_error)
}

#[cfg(windows)]
fn write_helper_plan(
    path: &Path,
    plan: &application_updater::helper_plan::ApplicationUpgradeHelperPlan,
) -> ApplicationUpgradeResult<()> {
    application_updater::windows_handoff::write_helper_plan(path, plan).map_err(map_updater_error)
}

#[cfg(windows)]
fn copy_and_spawn_windows_upgrade_helper(
    helper_path: &Path,
    plan_path: &Path,
) -> ApplicationUpgradeResult<()> {
    application_updater::windows_handoff::copy_and_spawn_windows_upgrade_helper(
        helper_path,
        plan_path,
    )
    .map_err(map_updater_error)
}

// Why a run waiting on a Windows restart can no longer be finished by it, or
// `None` while it still can.
//
// A restart after the journal was written that still booted a build other
// than the one the journal named means the installer's pending replacement
// never happened, and no later restart will make it happen. A wait past
// `REBOOT_WAIT_LIMIT` is given up on whatever booted. A journal with no
// written time cannot be judged by either rule and keeps waiting.
fn abandoned_reboot_wait(
    outcome: RebootRequiredOutcome,
    written_at: Option<Timestamp>,
    now: Timestamp,
) -> Option<AbandonedReboot> {
    match outcome {
        RebootRequiredOutcome::Complete => None,
        RebootRequiredOutcome::NotInstalled => Some(AbandonedReboot::DidNotInstall),
        RebootRequiredOutcome::AwaitReboot => written_at
            .filter(|written_at| now.duration_since(*written_at) >= REBOOT_WAIT_LIMIT)
            .map(|_| AbandonedReboot::WaitExpired),
    }
}

fn recreate_staging_dir(path: &Path) -> ApplicationUpgradeResult<()> {
    application_updater::pipeline::recreate_staging_dir(path).map_err(map_updater_error)
}

fn staging_space_requirement(artifact: &UpgradeArtifact) -> u64 {
    application_updater::pipeline::staging_space_requirement(artifact)
}

// The free-space admission check, over Weaver's own disk probe.
fn ensure_available_space(path: &Path, required_bytes: u64) -> ApplicationUpgradeResult<()> {
    let at = weaver_server_disk::store::Location::local(path);
    let space = crate::operations::StorageCapacity::read_nearest_now(&at)
        .map_err(|error| ApplicationUpgradeError::Repository(UpgradeFault::Space(error)))?;
    if space.available_bytes < required_bytes {
        return Err(ApplicationUpgradeError::Validation(
            UpgradeRefusal::NoSpace {
                needed: required_bytes,
                available: space.available_bytes,
            },
        ));
    }
    Ok(())
}

fn write_journal(path: &Path, journal: &ApplicationUpgradeJournal) -> ApplicationUpgradeResult<()> {
    application_updater::journal::write_journal(path, journal).map_err(map_updater_error)
}

fn load_journal(path: &Path) -> ApplicationUpgradeResult<Option<ApplicationUpgradeJournal>> {
    application_updater::journal::load_journal(path).map_err(map_updater_error)
}

// Persist a terminal status observed by the temporary upgrade helper.
pub fn application_upgrade_helper_update_journal(
    path: &Path,
    phase: ApplicationUpgradePhase,
    helper_error: Option<&HelperFault>,
) -> ApplicationUpgradeResult<()> {
    application_updater::journal::application_upgrade_helper_update_journal(
        path,
        phase,
        helper_error,
    )
    .map_err(map_updater_error)
}

fn remove_file_if_exists(path: &Path) -> ApplicationUpgradeResult<()> {
    application_updater::journal::remove_file_if_exists(path).map_err(map_updater_error)
}

fn remove_dir_if_exists(path: &Path) -> ApplicationUpgradeResult<()> {
    application_updater::journal::remove_dir_if_exists(path).map_err(map_updater_error)
}

// Resolve a path through symlinks, falling back to the path as given.
fn canonical_path(path: &Path) -> PathBuf {
    application_updater::pipeline::canonical_path(path)
}

// [`fetch_upgrade_manifest`] against a local server with signature
// verification stubbed, so the fetch order can be exercised without a genuine
// signed release for every case.
#[cfg(test)]
async fn fetch_upgrade_manifest_with_overrides(
    client: &reqwest::Client,
    release_tag: &str,
    overrides: application_updater::pipeline::UpgradeManifestFetchOverrides<'_>,
) -> ApplicationUpgradeResult<FetchedUpgradeManifest> {
    application_updater::pipeline::fetch_upgrade_manifest_with_overrides(
        &WEAVER_PRODUCT,
        client,
        release_tag,
        overrides,
    )
    .await
    .map_err(map_updater_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::update_check::{FetchOutcome, ReleaseFetcher, ReleaseInfo};
    use application_updater::manifest::{
        UpgradeArchitecture, UpgradeArchive, UpgradeArtifactMember, UpgradeChannel, UpgradePlatform,
    };
    use application_updater::pipeline::{UpgradeManifestFetchOverrides, UpgradeManifestGeneration};
    use std::fs;
    use std::future::Future;
    use std::pin::Pin;

    const TEST_TAG: &str = "weaver-v99.0.0";
    const TEST_VERSION: &str = "99.0.0";

    // -- fixtures -----------------------------------------------------------

    // A release checker that has already found `version`, without a network.
    struct StubReleaseFetcher {
        version: Option<String>,
    }

    impl ReleaseFetcher for StubReleaseFetcher {
        fn fetch_latest<'a>(
            &'a self,
            _etag: Option<&'a str>,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<FetchOutcome, crate::update_check::UpdateCheckFault>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                Ok(FetchOutcome::Fetched {
                    release: self.version.as_ref().map(|version| ReleaseInfo {
                        version: version.clone(),
                        url: None,
                        published_at_epoch_ms: None,
                    }),
                    etag: None,
                })
            })
        }
    }

    fn portable_assessment() -> InstallationAssessment {
        InstallationAssessment {
            kind: InstallationKind::Portable,
            owner: ManagementOwner::InApp,
            eligible: true,
            reason: EligibilityReason::Eligible,
            tray_supervised: false,
        }
    }

    async fn service_with_update(
        profile_dir: &Path,
        latest_version: Option<&str>,
        assessment: InstallationAssessment,
        executable_path: Option<PathBuf>,
    ) -> ApplicationUpgradeService {
        let db = Database::open_in_memory().expect("in-memory database");
        let update_check = UpdateCheckService::with_fetcher_enabled(
            db.clone(),
            Arc::new(StubReleaseFetcher {
                version: latest_version.map(str::to_string),
            }),
            true,
        );
        let _ = update_check.run_check().await;
        ApplicationUpgradeService::new(
            db,
            update_check,
            profile_dir,
            assessment,
            executable_path,
            crate::proxies::direct_runtime(),
        )
    }

    fn test_request(executable_path: PathBuf) -> UpgradeJobRequest {
        UpgradeJobRequest {
            expected_tag: TEST_TAG.to_string(),
            expected_version: TEST_VERSION.to_string(),
            installation_kind: InstallationKind::Portable,
            executable_path: Some(executable_path),
            tray_supervised: false,
        }
    }

    fn runtime_platform() -> UpgradePlatform {
        match std::env::consts::OS {
            "linux" => UpgradePlatform::Linux,
            "macos" => UpgradePlatform::Darwin,
            "windows" => UpgradePlatform::Windows,
            os => panic!("unsupported upgrade test platform {os}"),
        }
    }

    fn runtime_architecture() -> UpgradeArchitecture {
        match std::env::consts::ARCH {
            "x86_64" => UpgradeArchitecture::X86_64,
            "aarch64" => UpgradeArchitecture::Arm64,
            arch => panic!("unsupported upgrade test architecture {arch}"),
        }
    }

    #[cfg(unix)]
    fn tar_gz(members: &[(&str, &[u8], u32)]) -> Vec<u8> {
        let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut archive = tar::Builder::new(encoder);
        for (path, bytes, mode) in members {
            let mut header = tar::Header::new_gnu();
            header.set_path(path).expect("set archive path");
            header.set_size(bytes.len() as u64);
            header.set_mode(*mode);
            header.set_cksum();
            archive
                .append(&header, *bytes)
                .expect("append archive member");
        }
        archive
            .into_inner()
            .expect("finish archive")
            .finish()
            .expect("finish gzip")
    }

    fn portable_manifest(bytes: &[u8], members: Vec<UpgradeArtifactMember>) -> UpgradeManifest {
        UpgradeManifest {
            schema: super::super::UPGRADE_MANIFEST_SCHEMA_VERSION.to_string(),
            tag: TEST_TAG.to_string(),
            version: TEST_VERSION.to_string(),
            artifacts: vec![UpgradeArtifact {
                platform: runtime_platform(),
                arch: runtime_architecture(),
                channel: UpgradeChannel::Portable,
                asset_name: "weaver-portable.tar.gz".to_string(),
                url: format!(
                    "https://github.com/scryer-media/weaver/releases/download/{TEST_TAG}/weaver-portable.tar.gz"
                ),
                size: bytes.len() as u64,
                blake3: blake3::hash(bytes).to_hex().to_string(),
                archive: UpgradeArchive::TarGz,
                members,
            }],
        }
    }

    // A one-route local server, so the download path is exercised over real
    // HTTP without reaching the network.
    async fn local_server(router: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a local port");
        let address = listener.local_addr().expect("local address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://{address}")
    }

    // The upgrade client is `https_only`, which a local test server is not, so
    // the tests drive the shared pipeline with a plain client — exactly the
    // client the shipped code would build minus the TLS requirement.
    fn test_http_client() -> reqwest::Client {
        reqwest::Client::new()
    }

    // -- admission ----------------------------------------------------------

    #[tokio::test]
    async fn an_empty_request_field_is_refused_before_anything_is_fetched() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        for (tag, version, expected) in [
            ("  ", TEST_VERSION, "expectedTag must not be empty"),
            (TEST_TAG, " ", "expectedVersion must not be empty"),
        ] {
            let error = service
                .start(ApplicationUpgradeStartRequest {
                    expected_tag: tag.to_string(),
                    expected_version: version.to_string(),
                })
                .await
                .expect_err("an empty field is refused");
            assert_eq!(error.to_string(), expected);
        }
    }

    // The release checker is the only source of what may be installed: a tag or
    // version the operator asks for that it has not published is refused, so a
    // crafted mutation cannot point the upgrade at an arbitrary release.
    #[tokio::test]
    async fn only_the_release_the_checker_found_may_be_installed() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;

        let error = service
            .start(ApplicationUpgradeStartRequest {
                expected_tag: TEST_TAG.to_string(),
                expected_version: "98.0.0".to_string(),
            })
            .await
            .expect_err("a version the checker did not find is refused");
        assert_eq!(
            error.to_string(),
            "expectedVersion does not match the available release"
        );

        let error = service
            .start(ApplicationUpgradeStartRequest {
                expected_tag: "v99.0.0".to_string(),
                expected_version: TEST_VERSION.to_string(),
            })
            .await
            .expect_err("a tag that is not this version's release tag is refused");
        assert_eq!(
            error.to_string(),
            "expectedTag does not match the available release"
        );
    }

    #[tokio::test]
    async fn an_upgrade_is_refused_when_nothing_newer_was_found() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service = service_with_update(temp.path(), None, portable_assessment(), None).await;
        let error = service
            .start(ApplicationUpgradeStartRequest {
                expected_tag: TEST_TAG.to_string(),
                expected_version: TEST_VERSION.to_string(),
            })
            .await
            .expect_err("nothing to install");
        assert_eq!(error.to_string(), "no application update is available");
    }

    // An installation the classifier says is managed by someone else — Docker,
    // Homebrew, winget, a Windows service — never replaces its own files.
    #[tokio::test]
    async fn an_ineligible_installation_never_upgrades_itself() {
        let temp = tempfile::tempdir().expect("tempdir");
        let assessment = InstallationAssessment {
            kind: InstallationKind::Docker,
            owner: ManagementOwner::Operator,
            eligible: false,
            reason: EligibilityReason::ManagedByDocker,
            tray_supervised: false,
        };
        let service = service_with_update(temp.path(), Some(TEST_VERSION), assessment, None).await;
        let error = service
            .start(ApplicationUpgradeStartRequest {
                expected_tag: TEST_TAG.to_string(),
                expected_version: TEST_VERSION.to_string(),
            })
            .await
            .expect_err("a managed installation is refused");
        assert!(
            error.to_string().contains("managed_by_docker"),
            "{error} names the reason"
        );
    }

    // Eligible by the classifier but a layout this build does not replace in
    // place: the kind check is separate so a future eligible-but-unsupported
    // layout cannot slip through.
    #[tokio::test]
    async fn an_eligible_but_unsupported_layout_is_still_refused() {
        let temp = tempfile::tempdir().expect("tempdir");
        let assessment = InstallationAssessment {
            kind: InstallationKind::Unsupported,
            owner: ManagementOwner::InApp,
            eligible: true,
            reason: EligibilityReason::Eligible,
            tray_supervised: false,
        };
        let service = service_with_update(temp.path(), Some(TEST_VERSION), assessment, None).await;
        let error = service
            .start(ApplicationUpgradeStartRequest {
                expected_tag: TEST_TAG.to_string(),
                expected_version: TEST_VERSION.to_string(),
            })
            .await
            .expect_err("an unsupported layout is refused");
        assert_eq!(
            error.to_string(),
            "application upgrade installation is not eligible"
        );
    }

    // The published snapshot carries the tag the mutation must echo back, so the
    // UI never has to build a release tag itself.
    #[tokio::test]
    async fn the_snapshot_names_the_release_tag_for_the_available_version() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let snapshot = service.snapshot();
        assert_eq!(snapshot.update_version.as_deref(), Some(TEST_VERSION));
        assert_eq!(snapshot.update_tag.as_deref(), Some(TEST_TAG));
        assert!(snapshot.update_available);
        assert!(snapshot.eligible);
        assert_eq!(snapshot.installation_kind, InstallationKind::Portable);
        assert!(snapshot.active_run.is_none());
        assert!(snapshot.latest_run.is_none());
    }

    // -- the portable pipeline ----------------------------------------------

    #[cfg(unix)]
    #[tokio::test]
    async fn the_portable_pipeline_replaces_the_executable_and_asks_for_a_restart() {
        let temp = tempfile::tempdir().expect("tempdir");
        let executable_path = temp.path().join("bin/weaver");
        fs::create_dir_all(executable_path.parent().expect("executable parent"))
            .expect("create executable directory");
        fs::write(&executable_path, b"old executable").expect("write old executable");
        let new_binary = b"new executable";
        let archive = tar_gz(&[("weaver", new_binary, 0o755)]);
        let manifest = portable_manifest(
            &archive,
            vec![UpgradeArtifactMember {
                path: "weaver".to_string(),
                size: new_binary.len() as u64,
                executable: true,
            }],
        );
        let served = archive.clone();
        let base = local_server(axum::Router::new().route(
            "/artifact",
            axum::routing::get(move || {
                let served = served.clone();
                async move { served }
            }),
        ))
        .await;

        let profile_dir = temp.path().join("profile");
        let service = service_with_update(
            &profile_dir,
            Some(TEST_VERSION),
            portable_assessment(),
            Some(executable_path.clone()),
        )
        .await;
        let restart = RestartController::new();
        service.set_restart_controller(restart.clone()).await;

        let request = test_request(executable_path.clone());
        let run = ApplicationUpgradeRun::checking("test-run".to_string(), &request);
        let client = test_http_client();
        service
            .run_pipeline_with_dependencies(
                &run,
                &request,
                &manifest,
                UpgradePipelineDependencies {
                    client: &client,
                    artifact_url_override: Some(&format!("{base}/artifact")),
                    ensure_available_space,
                    rename: rename_path,
                },
            )
            .await
            .expect("the portable pipeline succeeds");

        assert_eq!(
            fs::read(&executable_path).expect("replacement executable"),
            new_binary
        );
        let backup_path = PathBuf::from(format!(
            "{}.pre-upgrade-{WEAVER_VERSION}",
            executable_path.display()
        ));
        assert_eq!(
            fs::read(&backup_path).expect("backup executable"),
            b"old executable"
        );
        // The journal is what the next boot recovers from, so it must name the
        // promoted executable and its backup.
        let journal = load_journal(&service.journal_path())
            .expect("read journal")
            .expect("the promotion wrote a journal");
        assert_eq!(journal.schema, JOURNAL_SCHEMA);
        assert_eq!(
            journal.phase,
            Tolerant::Known(ApplicationUpgradePhase::Restarting)
        );
        assert_eq!(journal.expected_version, TEST_VERSION);
        assert_eq!(journal.executable_path, executable_path);
        assert_eq!(journal.backup_paths, vec![backup_path]);
        assert!(!journal.macos_bundle_upgrade);
        // A portable promotion re-execs in place; it is not a bundle relaunch.
        assert_eq!(
            restart.requested().await,
            weaver_server_base::runtime::restart::RestartAction::Restart
        );
    }

    // Trust-root priming talks to the Sigstore TUF repository, so it may never
    // finish on an offline host. The upgrade must not wait for it: verification
    // falls back to the trust snapshot the build embeds.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_pipeline_does_not_wait_for_sigstore_trust_root_priming() {
        let priming = crate::application_upgrade::trust::spawn_trust_root_priming_for_test(|| {
            std::future::pending::<Result<(), crate::application_upgrade::trust::TrustRefreshFault>>(
            )
        });

        let temp = tempfile::tempdir().expect("tempdir");
        let executable_path = temp.path().join("bin/weaver");
        fs::create_dir_all(executable_path.parent().expect("executable parent"))
            .expect("create executable directory");
        fs::write(&executable_path, b"old executable").expect("write old executable");
        let new_binary = b"new executable";
        let archive = tar_gz(&[("weaver", new_binary, 0o755)]);
        let manifest = portable_manifest(
            &archive,
            vec![UpgradeArtifactMember {
                path: "weaver".to_string(),
                size: new_binary.len() as u64,
                executable: true,
            }],
        );
        let served = archive.clone();
        let base = local_server(axum::Router::new().route(
            "/artifact",
            axum::routing::get(move || {
                let served = served.clone();
                async move { served }
            }),
        ))
        .await;

        let profile_dir = temp.path().join("profile");
        let service = service_with_update(
            &profile_dir,
            Some(TEST_VERSION),
            portable_assessment(),
            Some(executable_path.clone()),
        )
        .await;
        service
            .set_restart_controller(RestartController::new())
            .await;

        let request = test_request(executable_path.clone());
        let run = ApplicationUpgradeRun::checking("test-run".to_string(), &request);
        let client = test_http_client();
        service
            .run_pipeline_with_dependencies(
                &run,
                &request,
                &manifest,
                UpgradePipelineDependencies {
                    client: &client,
                    artifact_url_override: Some(&format!("{base}/artifact")),
                    ensure_available_space,
                    rename: rename_path,
                },
            )
            .await
            .expect("the pipeline finishes while priming is still pending");

        assert_eq!(
            fs::read(&executable_path).expect("replacement executable"),
            new_binary
        );
        assert!(
            !priming.is_finished(),
            "the priming task must still be pending, proving nothing awaited it"
        );
        priming.abort();
    }

    // A pipeline whose manifest disagrees with the admitted request stops before
    // anything is downloaded: the signed manifest and the request must name the
    // same release.
    #[tokio::test]
    async fn a_manifest_that_disagrees_with_the_request_is_refused() {
        let temp = tempfile::tempdir().expect("tempdir");
        let executable_path = temp.path().join("weaver");
        fs::write(&executable_path, b"old").expect("write executable");
        let service = service_with_update(
            temp.path(),
            Some(TEST_VERSION),
            portable_assessment(),
            Some(executable_path.clone()),
        )
        .await;
        let request = test_request(executable_path);
        let run = ApplicationUpgradeRun::checking("test-run".to_string(), &request);
        let client = test_http_client();

        let mut manifest = portable_manifest(b"payload", Vec::new());
        manifest.tag = "weaver-v0.0.1".to_string();
        let error = service
            .run_pipeline_with_dependencies(
                &run,
                &request,
                &manifest,
                UpgradePipelineDependencies {
                    client: &client,
                    artifact_url_override: None,
                    ensure_available_space,
                    rename: rename_path,
                },
            )
            .await
            .expect_err("a mismatched tag is refused");
        assert_eq!(
            error.to_string(),
            "upgrade manifest tag does not match expectedTag"
        );

        let mut manifest = portable_manifest(b"payload", Vec::new());
        manifest.version = "1.2.3".to_string();
        let error = service
            .run_pipeline_with_dependencies(
                &run,
                &request,
                &manifest,
                UpgradePipelineDependencies {
                    client: &client,
                    artifact_url_override: None,
                    ensure_available_space,
                    rename: rename_path,
                },
            )
            .await
            .expect_err("a mismatched version is refused");
        assert_eq!(
            error.to_string(),
            "upgrade manifest version does not match expectedVersion"
        );
    }

    // -- manifest fetch order -----------------------------------------------

    // v2 is preferred, and v1 is read only when the v2 asset is *absent*.
    #[tokio::test]
    async fn the_v2_manifest_is_preferred_over_v1() {
        let temp = tempfile::tempdir().expect("tempdir");
        let _ = temp;
        let v1 = manifest_document(super::super::UPGRADE_MANIFEST_SCHEMA_VERSION, "portable");
        let v2 = manifest_document(super::super::UPGRADE_MANIFEST_V2_SCHEMA_VERSION, "portable");
        let base = manifest_server(Some(v2), Some(v1)).await;
        let fetched = fetch_upgrade_manifest_with_overrides(
            &test_http_client(),
            TEST_TAG,
            UpgradeManifestFetchOverrides {
                asset_base: Some(&base),
                verify_signature: Some(accept_any_signature),
            },
        )
        .await
        .expect("the v2 manifest is read");
        assert_eq!(fetched.generation, UpgradeManifestGeneration::V2);
    }

    #[tokio::test]
    async fn v1_is_read_only_when_the_v2_asset_is_absent() {
        let v1 = manifest_document(super::super::UPGRADE_MANIFEST_SCHEMA_VERSION, "portable");
        let base = manifest_server(None, Some(v1)).await;
        let fetched = fetch_upgrade_manifest_with_overrides(
            &test_http_client(),
            TEST_TAG,
            UpgradeManifestFetchOverrides {
                asset_base: Some(&base),
                verify_signature: Some(accept_any_signature),
            },
        )
        .await
        .expect("the v1 manifest is read");
        assert_eq!(fetched.generation, UpgradeManifestGeneration::V1);
    }

    // A v2 manifest that exists but does not validate is fatal. Falling back to
    // v1 on anything but a missing asset would hand an attacker a downgrade
    // oracle: break v2 and the client reads the older document instead.
    #[tokio::test]
    async fn a_broken_v2_manifest_never_falls_back_to_v1() {
        let v1 = manifest_document(super::super::UPGRADE_MANIFEST_SCHEMA_VERSION, "portable");
        let base = manifest_server(Some("{ not a manifest".to_string()), Some(v1)).await;
        let fetched = fetch_upgrade_manifest_with_overrides(
            &test_http_client(),
            TEST_TAG,
            UpgradeManifestFetchOverrides {
                asset_base: Some(&base),
                verify_signature: Some(accept_any_signature),
            },
        )
        .await;
        assert!(
            fetched.is_err(),
            "a broken v2 manifest is fatal rather than a fallback to v1"
        );
    }

    fn accept_any_signature(
        _manifest: &[u8],
        _bundle: &[u8],
        _tag: &str,
    ) -> Result<(), application_updater::Error> {
        Ok(())
    }

    // A minimal, valid manifest document for `schema`.
    fn manifest_document(schema: &str, channel: &str) -> String {
        let asset = "weaver-linux-x86_64-portable.tar.gz";
        weaver_json::json!({
            "schema": schema,
            "tag": TEST_TAG,
            "version": TEST_VERSION,
            "artifacts": [{
                "platform": "linux",
                "arch": "x86_64",
                "channel": channel,
                "asset_name": asset,
                "url": format!(
                    "https://github.com/scryer-media/weaver/releases/download/{TEST_TAG}/{asset}"
                ),
                "size": 12,
                "blake3": "0".repeat(64),
                "archive": "tar.gz",
                "members": [{ "path": "weaver", "size": 12, "executable": true }],
            }],
        })
        .to_string()
    }

    // A release-asset server that serves whichever manifests are present and
    // answers 404 for the rest — which is exactly what a release published
    // before v2 existed looks like.
    async fn manifest_server(v2: Option<String>, v1: Option<String>) -> url::Url {
        let mut router = axum::Router::new();
        for (asset, body) in [
            (WEAVER_PRODUCT.manifest_v2_asset_name, v2.clone()),
            (
                WEAVER_PRODUCT.manifest_v2_signature_asset_name,
                v2.map(|_| "bundle".to_string()),
            ),
            (WEAVER_PRODUCT.manifest_asset_name, v1.clone()),
            (
                WEAVER_PRODUCT.manifest_signature_asset_name,
                v1.map(|_| "bundle".to_string()),
            ),
        ] {
            if let Some(body) = body {
                router = router.route(
                    &format!("/download/{TEST_TAG}/{asset}"),
                    axum::routing::get(move || {
                        let body = body.clone();
                        async move { body }
                    }),
                );
            }
        }
        let base = local_server(router).await;
        url::Url::parse(&format!("{base}/download/")).expect("a parseable asset base")
    }

    // -- journal recovery ---------------------------------------------------

    fn journal_for(
        run_id: &str,
        expected_version: &str,
        executable_path: PathBuf,
        backup_path: PathBuf,
        phase: ApplicationUpgradePhase,
    ) -> ApplicationUpgradeJournal {
        ApplicationUpgradeJournal {
            schema: JOURNAL_SCHEMA.to_string(),
            run_id: run_id.to_string(),
            expected_version: expected_version.to_string(),
            expected_tag: format!("weaver-v{expected_version}"),
            executable_path,
            backup_path: backup_path.clone(),
            backup_paths: vec![backup_path],
            phase: Tolerant::Known(phase),
            helper_error: None,
            written_at: Some(Timestamp::now()),
            macos_bundle_upgrade: false,
            staging_dir: None,
        }
    }

    // The boot that follows a promotion is what decides the upgrade took: the
    // running version and the running program file must both be the ones the
    // journal named. When they are, the backup and the journal go away.
    #[tokio::test]
    async fn a_boot_of_the_expected_build_completes_the_run_and_drops_the_backup() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let executable = std::env::current_exe().expect("current executable");
        let backup_path = temp.path().join("weaver.pre-upgrade-old");
        fs::write(&backup_path, b"previous build").expect("write the backup");
        let journal = journal_for(
            "recovered-run",
            WEAVER_VERSION,
            executable,
            backup_path.clone(),
            ApplicationUpgradePhase::Restarting,
        );
        write_journal(&service.journal_path(), &journal).expect("write journal");

        let awaiting = service.finalize_journal().expect("finalize the journal");
        assert!(awaiting.is_empty(), "nothing is waiting on a reboot");
        let run = service
            .snapshot()
            .latest_run
            .expect("the recovered run is published");
        assert_eq!(run.run_id, "recovered-run");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Completed);
        assert_eq!(run.error, None);
        assert!(
            !backup_path.exists(),
            "a completed upgrade drops its backup"
        );
        assert!(
            !service.journal_path().exists(),
            "a completed upgrade drops its journal"
        );
    }

    // A boot that is not the expected build fails the run and keeps the backup:
    // the operator's way back must survive a failed upgrade.
    #[tokio::test]
    async fn a_boot_of_a_different_build_fails_the_run_and_keeps_the_backup() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let backup_path = temp.path().join("weaver.pre-upgrade-old");
        fs::write(&backup_path, b"previous build").expect("write the backup");
        let journal = journal_for(
            "recovered-run",
            "99.99.99",
            temp.path().join("some-other-weaver"),
            backup_path.clone(),
            ApplicationUpgradePhase::Restarting,
        );
        write_journal(&service.journal_path(), &journal).expect("write journal");

        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(
            run.error.as_deref(),
            Some("upgrade did not boot the expected version; backups preserved")
        );
        assert!(backup_path.exists(), "the way back is preserved");
    }

    // A restart that started the previous build fails the run, and the start
    // after it finds the build the journal named. That boot is the upgrade
    // having taken: the run completes and the backup and journal go away.
    #[tokio::test]
    async fn a_later_boot_of_the_expected_build_completes_a_run_failed_by_the_wrong_boot() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let backup_path = temp.path().join("weaver.pre-upgrade-old");
        fs::write(&backup_path, b"previous build").expect("write the backup");
        let wrong_boot = journal_for(
            "recovered-run",
            "99.99.99",
            std::env::current_exe().expect("current executable"),
            backup_path.clone(),
            ApplicationUpgradePhase::Restarting,
        );
        write_journal(&service.journal_path(), &wrong_boot).expect("write journal");
        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert!(service.journal_path().exists(), "the journal is kept");

        let expected_boot = ApplicationUpgradeJournal {
            expected_version: WEAVER_VERSION.to_string(),
            ..wrong_boot
        };
        write_journal(&service.journal_path(), &expected_boot).expect("write journal");
        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.run_id, "recovered-run");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Completed);
        assert_eq!(run.error, None);
        assert!(
            !backup_path.exists(),
            "a completed upgrade drops its backup"
        );
        assert!(!service.journal_path().exists());
    }

    // The build started after the wrong boot removed the journal and left the
    // run failed. With no journal, a build at or past the run's target
    // completes it; an older build and any other failure leave it alone.
    #[tokio::test]
    async fn a_run_failed_by_the_wrong_boot_completes_without_its_journal() {
        let failed = |target: &str, failure: ApplicationUpgradeFailure| ApplicationUpgradeRun {
            run_id: "journal-gone".to_string(),
            status: ApplicationUpgradeRunStatus::Failed,
            phase: Tolerant::Known(ApplicationUpgradePhase::Restarting),
            downloaded_bytes: 0,
            total_bytes: 0,
            target_version: target.to_string(),
            target_tag: release_tag_for_version(target),
            from_version: "0.0.1".to_string(),
            error: Some("it failed".to_string()),
            failure: Some(failure.into()),
            started_at_epoch_ms: 1,
            completed_at_epoch_ms: Some(2),
            installer_log_path: None,
        };
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;

        for target in [WEAVER_VERSION, "0.0.2"] {
            service.publish(failed(target, ApplicationUpgradeFailure::UnexpectedBoot));
            assert!(service.finalize_journal().expect("finalize").is_empty());
            let run = service.snapshot().latest_run.expect("the run is published");
            assert_eq!(
                run.status,
                ApplicationUpgradeRunStatus::Completed,
                "{target}"
            );
            assert_eq!(run.error, None);
        }

        service.publish(failed(
            "9999.0.0",
            ApplicationUpgradeFailure::UnexpectedBoot,
        ));
        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);

        service.publish(failed(WEAVER_VERSION, ApplicationUpgradeFailure::Other));
        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some("it failed"));
    }

    // A run that failed for any other reason stays failed whatever boots.
    #[tokio::test]
    async fn a_boot_of_the_expected_build_leaves_a_helper_failure_failed() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let journal = journal_for(
            "helper-run",
            WEAVER_VERSION,
            std::env::current_exe().expect("current executable"),
            temp.path().join("weaver.pre-upgrade-old"),
            ApplicationUpgradePhase::Restarting,
        );
        let failed = ApplicationUpgradeJournal {
            helper_error: Some("the installer refused to run".to_string()),
            ..journal.clone()
        };
        write_journal(&service.journal_path(), &failed).expect("write journal");
        assert!(service.finalize_journal().expect("finalize").is_empty());

        write_journal(&service.journal_path(), &journal).expect("write journal");
        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some("the installer refused to run"));
    }

    // A helper that recorded a failure fails the run on the next boot and clears
    // the recovery state it left behind.
    #[tokio::test]
    async fn a_helper_failure_recorded_in_the_journal_fails_the_run() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let mut journal = journal_for(
            "helper-run",
            WEAVER_VERSION,
            std::env::current_exe().expect("current executable"),
            temp.path().join("weaver.pre-upgrade-old"),
            ApplicationUpgradePhase::Restarting,
        );
        journal.helper_error = Some("the installer refused to run".to_string());
        write_journal(&service.journal_path(), &journal).expect("write journal");

        assert!(service.finalize_journal().expect("finalize").is_empty());
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some("the installer refused to run"));
        assert!(!service.journal_path().exists());
    }

    // A run waiting on an operating-system reboot stays running across the
    // restart, and is republished so a second upgrade cannot start behind it.
    #[tokio::test]
    async fn a_run_awaiting_a_reboot_stays_running_and_is_republished() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let journal = journal_for(
            "reboot-run",
            "99.99.99",
            temp.path().join("some-other-weaver"),
            temp.path().join("weaver.pre-upgrade-old"),
            ApplicationUpgradePhase::RebootRequired,
        );
        write_journal(&service.journal_path(), &journal).expect("write journal");

        let awaiting = service.finalize_journal().expect("finalize");
        assert_eq!(awaiting, vec!["reboot-run".to_string()]);
        let run = service
            .snapshot()
            .active_run
            .expect("the run is still active");
        assert_eq!(run.run_id, "reboot-run");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Running);
        assert!(
            service.journal_path().exists(),
            "the journal survives until the reboot happens"
        );
    }

    fn reboot_journal(
        temp: &Path,
        expected_version: &str,
        written_at: Timestamp,
    ) -> ApplicationUpgradeJournal {
        ApplicationUpgradeJournal {
            written_at: Some(written_at),
            ..journal_for(
                "reboot-run",
                expected_version,
                std::env::current_exe().expect("current executable"),
                temp.join("weaver.pre-upgrade-old"),
                ApplicationUpgradePhase::RebootRequired,
            )
        }
    }

    fn hours(hours: i64) -> SignedDuration {
        SignedDuration::from_hours(hours)
    }

    // The verdict on a reboot wait as the boot-time check reaches it: the
    // shared classification of this boot, then the time bound.
    fn judge(
        written_at: Option<Timestamp>,
        boot_time: Option<Timestamp>,
        now: Timestamp,
        expected_version_booted: bool,
        expected_executable_booted: bool,
    ) -> Option<AbandonedReboot> {
        abandoned_reboot_wait(
            reboot_required_outcome(
                written_at,
                boot_time,
                expected_version_booted,
                expected_executable_booted,
            ),
            written_at,
            now,
        )
    }

    #[test]
    fn a_reboot_wait_is_abandoned_only_when_no_restart_can_finish_it() {
        let written = Timestamp::now() - hours(48);
        let rebooted = Some(written + hours(1));
        let not_rebooted = Some(written - hours(1));
        let soon = written + hours(2);

        // The restart came and the previous build booted: the installer's
        // pending replacement never took.
        assert_eq!(
            judge(Some(written), rebooted, soon, false, true),
            Some(AbandonedReboot::DidNotInstall)
        );
        // No restart yet, or no boot time to judge by: wait on.
        assert_eq!(judge(Some(written), not_rebooted, soon, false, true), None);
        assert_eq!(judge(Some(written), None, soon, false, true), None);
        // A boot exactly at the write is not a boot after it.
        assert_eq!(judge(Some(written), Some(written), soon, false, true), None);
        // The expected build from another executable path is not evidence
        // the install failed: it keeps waiting, as the completion rule does.
        assert_eq!(judge(Some(written), rebooted, soon, true, false), None);
        // The expected build where the journal said is a completion, not an
        // abandonment.
        assert_eq!(judge(Some(written), rebooted, soon, true, true), None);

        // Past the limit, a wait no restart has finished is given up on.
        let expired = written + REBOOT_WAIT_LIMIT;
        for (boot_time, expected_version_booted, expected_executable_booted) in [
            (None, false, true),
            (not_rebooted, false, true),
            (not_rebooted, true, true),
            (rebooted, true, false),
        ] {
            assert_eq!(
                judge(
                    Some(written),
                    boot_time,
                    expired,
                    expected_version_booted,
                    expected_executable_booted
                ),
                Some(AbandonedReboot::WaitExpired),
                "{boot_time:?} {expected_version_booted} {expected_executable_booted}"
            );
        }
        assert_eq!(
            judge(Some(written), None, expired - hours(1), false, true),
            None
        );

        // A journal with no written time cannot be judged.
        assert_eq!(judge(None, rebooted, expired + hours(1), false, true), None);
    }

    // The installer's verbose log is found beside the journal by run id, is
    // recorded on the run, and is named in the reboot-wait failure.
    #[tokio::test]
    async fn an_abandoned_reboot_wait_names_and_records_the_installer_log() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let written = Timestamp::now() - hours(3);
        let journal = reboot_journal(temp.path(), "99.99.99", written);
        write_journal(&service.journal_path(), &journal).expect("write journal");
        let log_path = application_updater::msi_log_path_beside_journal(
            &service.journal_path(),
            &journal.run_id,
        )
        .expect("a safe run id");
        fs::write(&log_path, b"MSI (s) log").expect("write the installer log");
        let log_path = log_path.display().to_string();

        // While the run waits, the republished run already points at the log.
        let boot_before = written - hours(1);
        service
            .finalize_journal_at(Some(boot_before), Timestamp::now())
            .expect("finalize");
        let waiting = service.snapshot().active_run.expect("still waiting");
        assert_eq!(
            waiting.installer_log_path.as_deref(),
            Some(log_path.as_str())
        );

        let boot_after = written + hours(1);
        service
            .finalize_journal_at(Some(boot_after), Timestamp::now())
            .expect("finalize");
        let run = service.snapshot().latest_run.expect("published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.installer_log_path.as_deref(), Some(log_path.as_str()));
        assert_eq!(
            run.error,
            Some(format!(
                "{REBOOT_DID_NOT_INSTALL_ERROR} Installer log: {log_path}"
            ))
        );
        assert!(
            run.failure
                .as_ref()
                .and_then(StoredWord::known)
                .is_some_and(a_later_boot_can_complete),
            "a later boot of the expected build still recognizes the verdict"
        );
        assert!(
            std::path::Path::new(&log_path).exists(),
            "the log is left for the operator"
        );
    }

    // A run persisted before the log path existed still reads back.
    #[test]
    fn a_run_persisted_without_an_installer_log_path_reads_back() {
        let run: ApplicationUpgradeRun = weaver_json::from_value(weaver_json::json!({
            "run_id": "older",
            "status": "failed",
            "phase": "restarting",
            "downloaded_bytes": 0,
            "total_bytes": 0,
            "target_version": "1.2.3",
            "target_tag": "weaver-v1.2.3",
            "from_version": "1.2.2",
            "error": null,
            "started_at_epoch_ms": 1,
            "completed_at_epoch_ms": 2
        }))
        .expect("an older run reads back");
        assert_eq!(run.installer_log_path, None);
    }

    // A Windows restart that still boots the previous build fails the run: the
    // installer's pending replacement never happened, and waiting for another
    // restart would hold the upgrade surface shut for good. Nothing is removed.
    #[tokio::test]
    async fn a_restart_that_still_boots_the_previous_build_fails_the_reboot_wait() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let written = Timestamp::now() - hours(3);
        let backup_path = temp.path().join("weaver.pre-upgrade-old");
        fs::write(&backup_path, b"previous build").expect("write the backup");
        let journal = reboot_journal(temp.path(), "99.99.99", written);
        write_journal(&service.journal_path(), &journal).expect("write journal");

        let boot = written + hours(1);
        let awaiting = service
            .finalize_journal_at(Some(boot), Timestamp::now())
            .expect("finalize");
        assert!(
            awaiting.is_empty(),
            "nothing is waiting on a reboot any more"
        );
        let snapshot = service.snapshot();
        assert!(
            snapshot.active_run.is_none(),
            "admission reopens once the run is not active"
        );
        let run = snapshot.latest_run.expect("the run is published");
        assert_eq!(run.run_id, "reboot-run");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some(REBOOT_DID_NOT_INSTALL_ERROR));
        assert!(service.journal_path().exists(), "the journal is kept");
        assert!(backup_path.exists(), "nothing the upgrade left is removed");

        // Every later boot of the same build leaves the verdict alone.
        let later_boot = written + hours(2);
        assert!(
            service
                .finalize_journal_at(Some(later_boot), Timestamp::now())
                .expect("finalize")
                .is_empty()
        );
        let run = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some(REBOOT_DID_NOT_INSTALL_ERROR));
    }

    #[tokio::test(start_paused = true)]
    async fn reboot_wait_expires_without_another_startup() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let written = Timestamp::now();
        let journal = reboot_journal(temp.path(), "99.99.99", written);
        write_journal(&service.journal_path(), &journal).unwrap();
        service
            .finalize_journal_at(Some(written - hours(1)), written)
            .unwrap();
        let expiry =
            service.schedule_reboot_wait_expiry(journal, std::time::Duration::from_secs(60));
        assert!(service.snapshot().active_run.is_some());
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        expiry.await.unwrap();
        let snapshot = service.snapshot();
        assert!(snapshot.active_run.is_none());
        assert_eq!(
            snapshot.latest_run.unwrap().error.as_deref(),
            Some(REBOOT_WAIT_EXPIRED_ERROR)
        );
        assert!(service.journal_path().exists());
    }

    // Without a restart, the run waits — but not forever.
    #[tokio::test]
    async fn a_reboot_wait_is_given_up_after_the_limit() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let written = Timestamp::now() - REBOOT_WAIT_LIMIT - hours(1);
        let journal = reboot_journal(temp.path(), "99.99.99", written);
        write_journal(&service.journal_path(), &journal).expect("write journal");
        // Booted before the write: no restart since the installer asked for one.
        let boot = written - hours(1);

        let within_limit = written + REBOOT_WAIT_LIMIT - hours(1);
        assert_eq!(
            service
                .finalize_journal_at(Some(boot), within_limit)
                .expect("finalize"),
            vec!["reboot-run".to_string()],
            "inside the limit the run keeps waiting"
        );
        assert!(service.snapshot().active_run.is_some());

        assert!(
            service
                .finalize_journal_at(Some(boot), Timestamp::now())
                .expect("finalize")
                .is_empty()
        );
        let snapshot = service.snapshot();
        assert!(snapshot.active_run.is_none());
        let run = snapshot.latest_run.expect("the run is published");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some(REBOOT_WAIT_EXPIRED_ERROR));
        assert!(service.journal_path().exists(), "the journal is kept");
    }

    // A run given up on is still completed by the restart that finally
    // installs the build it was waiting for.
    #[tokio::test]
    async fn a_later_restart_into_the_expected_build_completes_an_abandoned_reboot_wait() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let written = Timestamp::now() - hours(3);
        let stale = reboot_journal(temp.path(), "99.99.99", written);
        write_journal(&service.journal_path(), &stale).expect("write journal");
        let boot = written + hours(1);
        service
            .finalize_journal_at(Some(boot), Timestamp::now())
            .expect("finalize");
        assert_eq!(
            service.snapshot().latest_run.expect("published").status,
            ApplicationUpgradeRunStatus::Failed
        );

        let installed = ApplicationUpgradeJournal {
            expected_version: WEAVER_VERSION.to_string(),
            ..stale
        };
        write_journal(&service.journal_path(), &installed).expect("write journal");
        assert!(
            service
                .finalize_journal_at(Some(boot), Timestamp::now())
                .expect("finalize")
                .is_empty()
        );
        let run = service.snapshot().latest_run.expect("published");
        assert_eq!(run.run_id, "reboot-run");
        assert_eq!(run.status, ApplicationUpgradeRunStatus::Completed);
        assert_eq!(run.error, None);
    }

    // A journal left behind by an older run never overwrites the newer run the
    // operator has started since.
    #[tokio::test]
    async fn a_stale_reboot_journal_does_not_replace_a_newer_run() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let written = Timestamp::now() - hours(3);
        let journal = reboot_journal(temp.path(), "99.99.99", written);
        write_journal(&service.journal_path(), &journal).expect("write journal");
        let request = test_request(temp.path().join("weaver"));
        let mut newer = ApplicationUpgradeRun::checking("newer-run".to_string(), &request);
        newer.status = ApplicationUpgradeRunStatus::Failed;
        newer.error = Some("the download was refused".to_string());
        service.publish(newer.clone());

        let boot = written + hours(1);
        assert!(
            service
                .finalize_journal_at(Some(boot), Timestamp::now())
                .expect("finalize")
                .is_empty()
        );
        assert_eq!(service.snapshot().latest_run, Some(newer));
    }

    // A journal from a schema this build does not know is a refusal, not a
    // silent skip: something else wrote it and this build must not act on it.
    #[tokio::test]
    async fn an_unknown_journal_schema_is_refused() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let mut journal = journal_for(
            "foreign-run",
            WEAVER_VERSION,
            std::env::current_exe().expect("current executable"),
            temp.path().join("weaver.pre-upgrade-old"),
            ApplicationUpgradePhase::Restarting,
        );
        journal.schema = "someone.else.journal.v1".to_string();
        write_journal(&service.journal_path(), &journal).expect("write journal");

        let error = service
            .finalize_journal()
            .expect_err("a foreign journal is refused");
        assert!(
            error.to_string().contains("someone.else.journal.v1"),
            "{error} names the schema"
        );
    }

    // A journal this build cannot place a run by is refused by its phase and
    // kept, whether the phase is one it knows or a later release's.
    #[tokio::test]
    async fn a_journal_of_an_unexpected_phase_is_refused_and_kept() {
        for (phase, told) in [
            (
                Tolerant::Known(ApplicationUpgradePhase::Applying),
                "unsupported application upgrade journal phase 'applying'",
            ),
            (
                Tolerant::Unknown("sideways".to_string()),
                "unsupported application upgrade journal phase 'sideways'",
            ),
        ] {
            let temp = tempfile::tempdir().expect("tempdir");
            let service =
                service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None)
                    .await;
            let journal = ApplicationUpgradeJournal {
                phase: phase.clone(),
                ..journal_for(
                    "odd-run",
                    WEAVER_VERSION,
                    std::env::current_exe().expect("current executable"),
                    temp.path().join("weaver.pre-upgrade-old"),
                    ApplicationUpgradePhase::Restarting,
                )
            };
            write_journal(&service.journal_path(), &journal).expect("write journal");

            let error = service
                .finalize_journal()
                .expect_err("the phase is refused");
            assert!(
                matches!(
                    &error,
                    ApplicationUpgradeError::Validation(UpgradeRefusal::JournalPhase(found))
                        if *found == phase
                ),
                "{error}"
            );
            assert_eq!(error.to_string(), told);
            assert!(service.journal_path().exists());
        }
    }

    // No journal is the ordinary case, and it must be silent.
    #[tokio::test]
    async fn a_boot_with_no_journal_finalizes_nothing() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        assert!(service.finalize_journal().expect("finalize").is_empty());
        assert!(service.snapshot().latest_run.is_none());
    }

    // A run that was still downloading when the process went away has no
    // journal, because nothing was promoted. The next boot fails it outright:
    // it must neither show as running forever nor block the next attempt.
    #[tokio::test]
    async fn a_running_run_with_no_journal_is_failed_on_the_next_boot() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let request = test_request(temp.path().join("weaver"));
        let mut run = ApplicationUpgradeRun::checking("interrupted-run".to_string(), &request);
        run.phase = Tolerant::Known(ApplicationUpgradePhase::Downloading);
        service.publish(run);
        let staging = service.staging_dir();
        fs::create_dir_all(&staging).expect("staging dir");
        fs::write(staging.join("artifact"), b"partial").expect("partial download");

        assert!(service.finalize_journal().expect("finalize").is_empty());
        let snapshot = service.snapshot();
        let failed = snapshot.latest_run.expect("the run is still published");
        assert_eq!(failed.run_id, "interrupted-run");
        assert_eq!(failed.status, ApplicationUpgradeRunStatus::Failed);
        assert!(
            failed
                .error
                .as_deref()
                .is_some_and(|error| error.contains("interrupted by a restart")),
            "{:?} names the interruption",
            failed.error
        );
        assert!(snapshot.active_run.is_none(), "a failed run is not active");
        assert!(!staging.exists(), "the partial download is removed");
    }

    // A run carried over from the previous process — rehydrated from a journal
    // that is waiting on a reboot — holds no admission lock here, so the
    // single-flight rule has to come from the published state.
    #[tokio::test]
    async fn a_second_upgrade_is_refused_while_a_carried_over_run_is_still_running() {
        let temp = tempfile::tempdir().expect("tempdir");
        let service =
            service_with_update(temp.path(), Some(TEST_VERSION), portable_assessment(), None).await;
        let request = test_request(temp.path().join("weaver"));
        for (phase, told) in [
            (
                Tolerant::Known(ApplicationUpgradePhase::RebootRequired),
                "reboot_required",
            ),
            (Tolerant::Unknown("sideways".to_string()), "unknown"),
        ] {
            let mut run = ApplicationUpgradeRun::checking("carried-over".to_string(), &request);
            run.phase = phase;
            service.publish(run);

            let error = service
                .start(ApplicationUpgradeStartRequest {
                    expected_tag: TEST_TAG.to_string(),
                    expected_version: TEST_VERSION.to_string(),
                })
                .await
                .expect_err("a carried-over running run refuses a second start");
            assert_eq!(
                error.to_string(),
                format!(
                    "an application upgrade is already running (run carried-over, phase {told})"
                )
            );
        }
    }

    // The persisted run holds a phase by its word, and one it does not know
    // reads and writes back as it was.
    #[test]
    fn a_stored_run_keeps_the_word_of_its_phase() {
        let request = test_request(PathBuf::from("weaver"));
        for (phase, word) in [
            (ApplicationUpgradePhase::Checking, "checking"),
            (ApplicationUpgradePhase::Downloading, "downloading"),
            (ApplicationUpgradePhase::Verifying, "verifying"),
            (ApplicationUpgradePhase::Staging, "staging"),
            (ApplicationUpgradePhase::Applying, "applying"),
            (
                ApplicationUpgradePhase::AwaitingElevation,
                "awaiting_elevation",
            ),
            (ApplicationUpgradePhase::Restarting, "restarting"),
            (ApplicationUpgradePhase::RebootRequired, "reboot_required"),
        ]
        .map(|(phase, word)| (Tolerant::Known(phase), word))
        .into_iter()
        .chain([(Tolerant::Unknown("sideways".to_string()), "sideways")])
        {
            let mut run = ApplicationUpgradeRun::checking("stored".to_string(), &request);
            run.phase = phase;
            let stored = weaver_json::to_string(&run).expect("write the run");
            assert!(
                stored.contains(&format!("\"phase\":\"{word}\"")),
                "{stored}"
            );
            assert_eq!(
                weaver_json::from_str::<ApplicationUpgradeRun>(&stored).expect("read the run"),
                run
            );
        }
    }

    // The run survives a restart through the settings row, so the UI that
    // triggered the upgrade still sees its outcome after the process it
    // replaced has gone.
    #[tokio::test]
    async fn a_published_run_is_restored_from_settings_on_the_next_start() {
        let temp = tempfile::tempdir().expect("tempdir");
        let db = Database::open_in_memory().expect("in-memory database");
        let update_check = UpdateCheckService::with_fetcher_enabled(
            db.clone(),
            Arc::new(StubReleaseFetcher {
                version: Some(TEST_VERSION.to_string()),
            }),
            true,
        );
        let service = ApplicationUpgradeService::new(
            db.clone(),
            update_check.clone(),
            temp.path(),
            portable_assessment(),
            None,
            crate::proxies::direct_runtime(),
        );
        let request = test_request(temp.path().join("weaver"));
        let mut run = ApplicationUpgradeRun::checking("persisted-run".to_string(), &request);
        run.status = ApplicationUpgradeRunStatus::Completed;
        service.publish(run.clone());

        let restarted = ApplicationUpgradeService::new(
            db,
            update_check,
            temp.path(),
            portable_assessment(),
            None,
            crate::proxies::direct_runtime(),
        );
        assert_eq!(restarted.snapshot().latest_run, Some(run));
        assert!(
            restarted.snapshot().active_run.is_none(),
            "a finished run is not active"
        );
    }

    // A failure after the pipeline advanced reports where it stopped, not
    // the `checking` snapshot the upgrade task was started with.
    #[tokio::test]
    async fn a_late_failure_keeps_the_phase_and_bytes_it_reached() {
        let temp = tempfile::tempdir().expect("tempdir");
        let db = Database::open_in_memory().expect("in-memory database");
        let update_check = UpdateCheckService::with_fetcher_enabled(
            db.clone(),
            Arc::new(StubReleaseFetcher {
                version: Some(TEST_VERSION.to_string()),
            }),
            true,
        );
        let service = ApplicationUpgradeService::new(
            db,
            update_check,
            temp.path(),
            portable_assessment(),
            None,
            crate::proxies::direct_runtime(),
        );
        let request = test_request(temp.path().join("weaver"));
        let started = ApplicationUpgradeRun::checking("late-failure".to_string(), &request);
        service.publish(started.clone());
        service.advance(&started, ApplicationUpgradePhase::Staging, 4096, 8192);

        service.fail_run(&started, RunFailure::other("staging failed"));

        let failed = service.snapshot().latest_run.expect("the run is published");
        assert_eq!(failed.status, ApplicationUpgradeRunStatus::Failed);
        assert_eq!(
            failed.phase,
            Tolerant::Known(ApplicationUpgradePhase::Staging)
        );
        assert_eq!(failed.downloaded_bytes, 4096);
        assert_eq!(failed.total_bytes, 8192);
        assert_eq!(failed.error.as_deref(), Some("staging failed"));
    }
}
