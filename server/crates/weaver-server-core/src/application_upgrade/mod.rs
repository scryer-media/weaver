// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// In-application upgrades.
//
// The upgrade mechanics — manifest validation, installation classification,
// download, verification, extraction, promotion, rollback, the durable journal
// and the Windows helper handoff — live in the shared `application-updater`
// crate. This module owns everything Weaver-specific: its product identity,
// the service that orchestrates a run, and the names the rest of the workspace
// imports from here.

mod error;
pub mod manifest;
mod phase;
mod product;
mod service;
pub(crate) mod trust;

pub use error::{
    ApplicationUpgradeError, ApplicationUpgradeFailure, ApplicationUpgradeResult,
    map_updater_error, to_updater_error,
};
pub use phase::ApplicationUpgradePhase;
pub use product::{
    APPLICATION_UPGRADE_HELPER_PLAN_SCHEMA, JOURNAL_SCHEMA, UPGRADE_MANIFEST_SCHEMA_VERSION,
    UPGRADE_MANIFEST_V2_SCHEMA_VERSION, WEAVER_PRODUCT,
};
pub use trust::{install_default_rustls_provider, spawn_sigstore_trust_root_priming};

pub use service::{
    ApplicationUpgradeRun, ApplicationUpgradeRunStatus, ApplicationUpgradeService,
    ApplicationUpgradeSnapshot, ApplicationUpgradeStartRequest,
    application_upgrade_helper_update_journal, phases,
};

// When the operating system last booted, where the platform can say.
//
// A reboot-required upgrade is only finished by a boot that happened after
// the journal was written, so without this the run stays Running forever and
// blocks every upgrade behind it. Windows reports the time since boot with
// `GetTickCount64`; other platforms have no reboot-required path, so they
// answer `None` and the journal keeps waiting as it did.
#[cfg(windows)]
pub fn operating_system_boot_time() -> Option<jiff::Timestamp> {
    // SAFETY: `GetTickCount64` reads a counter and takes no arguments.
    let uptime_ms = unsafe { windows_sys::Win32::System::SystemInformation::GetTickCount64() };
    let uptime = jiff::SignedDuration::from_millis(i64::try_from(uptime_ms).ok()?);
    jiff::Timestamp::now().checked_sub(uptime).ok()
}

// When the operating system last booted. Not reported off Windows, which is
// the only platform with a reboot-required upgrade phase.
#[cfg(not(windows))]
pub fn operating_system_boot_time() -> Option<jiff::Timestamp> {
    None
}

// Classify this installation from live startup evidence.
//
// The observation and the judgement both live in the shared crate; this binds
// them to Weaver's environment markers, registry key and write-probe prefix.
pub fn collect_installation_assessment() -> InstallationAssessment {
    // On Android the app package owns the binary and replaces it: Weaver
    // never upgrades itself there, and probes nothing to decide so.
    #[cfg(target_os = "android")]
    {
        InstallationAssessment::default()
    }
    #[cfg(not(target_os = "android"))]
    {
        application_updater::evidence::collect_installation_assessment(&WEAVER_PRODUCT)
    }
}

pub use application_updater::helper_plan::{
    APPLICATION_UPGRADE_HELPER_WAIT_BUDGET, ApplicationUpgradeHelperMode,
    ApplicationUpgradeHelperOwner, ApplicationUpgradeHelperPlan, ApplicationUpgradeHelperRelaunch,
    ApplicationUpgradeHelperReplacement, MsiHelperJournalTransition, PortableReplacementOperations,
    WRITE_PROBE_PERMISSION_DENIED, WriteProbeOutcome, classify_write_probe_error,
    helper_wait_remaining, helper_write_probe_required, msi_exit_code_transition,
    msi_install_succeeded, open_process_failure_means_exited, path_is_within,
    portable_replacement_operations, portable_replacement_rollback_operations,
    reboot_required_completion_allowed, should_restore_tray_startup,
};
pub use application_updater::installation::{
    EligibilityReason, InstallationAssessment, InstallationEvidence, InstallationKind,
    InstallationOs, ManagementOwner, classify_installation, macos_app_bundle_path,
};
pub use application_updater::journal::ApplicationUpgradeJournal;
