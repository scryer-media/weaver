// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The boundary between Weaver's upgrade errors and the shared upgrade core.
//
// Weaver's own [`weaver_server_base::error::Error`] covers configuration and I/O, which is
// not the shape an upgrade fails in: the three outcomes that matter to the API
// are "the request was wrong", "the machine was wrong", and "there is nothing
// there". Those are exactly the shared core's non-host variants, so this type
// maps onto them one-for-one and a host error that travels through an injected
// seam comes back as the very same variant and message it left as.

use std::path::PathBuf;

use application_updater::fault::{NotFoundFault, RepositoryFault, ValidationFault};
use application_updater::installation::EligibilityReason;
use application_updater::manifest::Tolerant;
use weaver_server_base::closed_words::closed_words;

use weaver_server_disk::store::DiskProbeError;

use super::ApplicationUpgradePhase;
use crate::jobs::stored_word::ClosedWord;
use crate::proxies::FetchFailure;

// What of the request, the manifest or the installation was not acceptable.
#[derive(Debug, thiserror::Error)]
pub enum UpgradeRefusal {
    #[error("expectedTag must not be empty")]
    TagEmpty,
    #[error("expectedVersion must not be empty")]
    VersionEmpty,
    #[error("no application update is available")]
    NothingAvailable,
    #[error("expectedVersion does not match the available release")]
    VersionMismatch,
    #[error("expectedTag does not match the available release")]
    TagMismatch,
    #[error("expectedVersion must be strictly newer than the running version")]
    NotNewer,
    #[error("application upgrade installation is not eligible")]
    NotEligible,
    #[error("an application upgrade is already running")]
    AlreadyRunning,
    #[error("upgrade manifest tag does not match expectedTag")]
    ManifestTag,
    #[error("upgrade manifest version does not match expectedVersion")]
    ManifestVersion,
    #[error("running executable has no parent directory")]
    NoInstallFolder,
    #[error("expectedVersion must be valid semver: {0}")]
    VersionNotSemver(semver::Error),
    #[error("this installation does not upgrade itself: {}", .0.as_str())]
    NotSelfUpgrading(EligibilityReason),
    // A phase this build does not know is told as just that.
    #[error(
        "an application upgrade is already running (run {run_id}, phase {})",
        .phase.map_or("unknown", |phase| phase.as_str())
    )]
    RunCarriedOver {
        run_id: String,
        phase: Option<ApplicationUpgradePhase>,
    },
    #[error("refusing to overwrite existing application backup '{}'", .0.display())]
    BackupExists(PathBuf),
    #[error("unsupported application upgrade journal schema '{0}'")]
    JournalSchema(String),
    #[error("unsupported application upgrade journal phase '{}'", .0.as_str())]
    JournalPhase(Tolerant<ApplicationUpgradePhase>),
    #[error(
        "insufficient free space for application upgrade: need {needed} bytes, have {available} bytes"
    )]
    NoSpace { needed: u64, available: u64 },
    // What the shared upgrade core refused.
    #[error("{0}")]
    Updater(ValidationFault),
}

// What of the machine, the network or the filesystem let an upgrade down.
#[derive(Debug, thiserror::Error)]
pub enum UpgradeFault {
    #[error("failed to resolve the running executable path")]
    NoExecutablePath,
    #[error("application upgrade restart controller is not configured")]
    NoRestartController,
    #[error("running application version is invalid: {0}")]
    RunningVersion(semver::Error),
    #[error("{0}")]
    Fetch(FetchFailure),
    #[error("failed to resolve running executable: {0}")]
    Executable(std::io::Error),
    #[error("failed to inspect upgrade filesystem space: {0}")]
    Space(DiskProbeError),
    // What failed the shared upgrade core.
    #[error("{0}")]
    Updater(RepositoryFault),
    // What failed a seam handed to the core.
    #[error("{0}")]
    Host(Box<dyn std::error::Error + Send + Sync>),
}

// Why an in-application upgrade could not proceed.
#[derive(Debug, thiserror::Error)]
pub enum ApplicationUpgradeError {
    // The request, the manifest or the installation is not acceptable. Maps to
    // a client error on the API surface.
    #[error("{0}")]
    Validation(UpgradeRefusal),
    // The machine, the network or the filesystem let us down.
    #[error("{0}")]
    Repository(UpgradeFault),
    // The host the releases are on answered with a server error.
    #[error("{0}")]
    ReleaseHostUnavailable(RepositoryFault),
    // A release asset or a run that should exist does not.
    #[error("{0}")]
    NotFound(NotFoundFault),
}

pub type ApplicationUpgradeResult<T> = Result<T, ApplicationUpgradeError>;

impl ApplicationUpgradeError {
    // The stable snake_case code the API reports alongside the message.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation(_) => "validation",
            Self::Repository(_) | Self::ReleaseHostUnavailable(_) => "repository",
            Self::NotFound(_) => "not_found",
        }
    }
}

// Wrap an upgrade error so it can travel through the shared core unchanged.
pub fn to_updater_error(error: ApplicationUpgradeError) -> application_updater::Error {
    application_updater::Error::host(error)
}

// Map a shared-core error onto the upgrade error it is reported as.
pub fn map_updater_error(error: application_updater::Error) -> ApplicationUpgradeError {
    match error {
        application_updater::Error::Validation(fault) => {
            ApplicationUpgradeError::Validation(UpgradeRefusal::Updater(fault))
        }
        application_updater::Error::Repository(fault) => {
            ApplicationUpgradeError::Repository(UpgradeFault::Updater(fault))
        }
        application_updater::Error::NotFound(fault) => ApplicationUpgradeError::NotFound(fault),
        application_updater::Error::Host(host) => {
            match host.downcast::<ApplicationUpgradeError>() {
                Ok(error) => *error,
                Err(error) => ApplicationUpgradeError::Repository(UpgradeFault::Host(error)),
            }
        }
    }
}

// The hosts a release, its manifest and its files are fetched from.
const RELEASE_HOSTS: [&str; 4] = [
    "github.com",
    "api.github.com",
    "release-assets.githubusercontent.com",
    "github-releases.githubusercontent.com",
];

// [`map_updater_error`] for a fetch from the release host: a 5xx answer of a
// release host is that host being down.
pub(super) fn map_fetch_error(error: application_updater::Error) -> ApplicationUpgradeError {
    match map_updater_error(error) {
        ApplicationUpgradeError::Repository(UpgradeFault::Updater(fault))
            if failed_request(&fault).is_some_and(is_a_release_host_outage) =>
        {
            ApplicationUpgradeError::ReleaseHostUnavailable(fault)
        }
        error => error,
    }
}

// The request a fault is the failure of, where it is one's.
fn failed_request(fault: &RepositoryFault) -> Option<&reqwest::Error> {
    match fault {
        RepositoryFault::BuildHttpClient(error)
        | RepositoryFault::Fetch { error, .. }
        | RepositoryFault::ReadFetched { error, .. }
        | RepositoryFault::DownloadArtifact(error)
        | RepositoryFault::ReadArtifactResponse(error) => Some(error),
        RepositoryFault::InvalidReleaseUrlBase(_)
        | RepositoryFault::ReleaseUrlBaseWithoutPath
        | RepositoryFault::CreateStagingFile(_)
        | RepositoryFault::WriteStagingFile(_)
        | RepositoryFault::FlushStagingFile(_)
        | RepositoryFault::OpenArtifact(_)
        | RepositoryFault::ReadArtifact(_)
        | RepositoryFault::OpenArchive(_)
        | RepositoryFault::CreateExtractedDirectory(_)
        | RepositoryFault::SetExtractedPermissions(_)
        | RepositoryFault::CreateStagingDirectory(_)
        | RepositoryFault::ProtectStagingDirectory(_)
        | RepositoryFault::ResolveExecutable
        | RepositoryFault::StatUpgradedExecutable(_)
        | RepositoryFault::StageReplacement(_)
        | RepositoryFault::RetainExecutable(_)
        | RepositoryFault::ReplaceExecutable(_)
        | RepositoryFault::ReplaceExecutableNotRestored { .. }
        | RepositoryFault::RunCodesign(_)
        | RepositoryFault::RetainBundle(_)
        | RepositoryFault::ReplaceBundle(_)
        | RepositoryFault::ReplaceBundleNotRestored { .. }
        | RepositoryFault::FailedAfterPromotion { .. }
        | RepositoryFault::InspectUpgradeDirectory { .. }
        | RepositoryFault::RemoveUpgradeDirectory { .. }
        | RepositoryFault::JournalHasNoParent
        | RepositoryFault::CreateJournalDirectory(_)
        | RepositoryFault::EncodeJournal(_)
        | RepositoryFault::CreateJournal(_)
        | RepositoryFault::WriteJournal(_)
        | RepositoryFault::FlushJournal(_)
        | RepositoryFault::ProtectJournal(_)
        | RepositoryFault::ActivateJournal(_)
        | RepositoryFault::ReadJournal(_)
        | RepositoryFault::RemoveFile { .. }
        | RepositoryFault::RemoveStagingDirectory { .. }
        | RepositoryFault::HelperPlanHasNoParent
        | RepositoryFault::CreateHelperDirectory(_)
        | RepositoryFault::EncodeHelperPlan(_)
        | RepositoryFault::WriteHelperPlan(_)
        | RepositoryFault::ActivateHelperPlan(_)
        | RepositoryFault::ResolveHelperSource(_)
        | RepositoryFault::CopyHelper(_)
        | RepositoryFault::SpawnHelper(_) => None,
    }
}

fn is_a_release_host_outage(error: &reqwest::Error) -> bool {
    error
        .status()
        .is_some_and(|status| status.is_server_error())
        && error.url().is_some_and(|url| {
            url.scheme() == "https"
                && url.port().is_none()
                && url
                    .host_str()
                    .is_some_and(|host| RELEASE_HOSTS.contains(&host))
        })
}

closed_words! {
    // Why a run failed, kept with the run.
    ApplicationUpgradeFailure {
        ReleaseHostUnavailable => "release_host_unavailable",
        // The boot after the promotion was not the build the run installed.
        UnexpectedBoot => "unexpected_boot",
        // Windows restarted, and the previous build still runs.
        RebootDidNotInstall => "reboot_did_not_install",
        // No Windows restart finished it in the time a run may wait for one.
        RebootWaitExpired => "reboot_wait_expired",
        // Anything else, which the run's error words.
        Other => "other",
    }
}

impl ClosedWord for ApplicationUpgradeFailure {
    fn word(self) -> &'static str {
        self.as_str()
    }

    fn of_word(word: &str) -> Option<Self> {
        Self::parse(word)
    }
}

impl From<&ApplicationUpgradeError> for ApplicationUpgradeFailure {
    fn from(error: &ApplicationUpgradeError) -> Self {
        match error {
            ApplicationUpgradeError::ReleaseHostUnavailable(_) => Self::ReleaseHostUnavailable,
            ApplicationUpgradeError::Validation(_)
            | ApplicationUpgradeError::Repository(_)
            | ApplicationUpgradeError::NotFound(_) => Self::Other,
        }
    }
}

#[cfg(test)]
mod tests {
    use application_updater::fault::UpgradeManifestFile;
    use reqwest::ResponseBuilderExt;

    use super::*;

    fn journal_not_found() -> NotFoundFault {
        NotFoundFault::Journal {
            path: PathBuf::from("journal.json"),
        }
    }

    // What `reqwest` makes of an answer with `status` from `url`, without one
    // being asked for.
    fn answered(status: u16, url: &str) -> reqwest::Error {
        let answer = http::Response::builder()
            .status(status)
            .url(url.parse().expect("an address"))
            .body("")
            .expect("an answer");
        reqwest::Response::from(answer)
            .error_for_status()
            .expect_err("a refusal")
    }

    fn fetch_faults(status: u16, url: &str) -> [RepositoryFault; 2] {
        [
            RepositoryFault::Fetch {
                file: UpgradeManifestFile::ManifestV2,
                error: answered(status, url),
            },
            RepositoryFault::DownloadArtifact(answered(status, url)),
        ]
    }

    #[test]
    fn host_errors_round_trip_through_the_shared_core_unchanged() {
        for (error, told, code) in [
            (
                ApplicationUpgradeError::Validation(UpgradeRefusal::NothingAvailable),
                "no application update is available",
                "validation",
            ),
            (
                ApplicationUpgradeError::Repository(UpgradeFault::NoRestartController),
                "application upgrade restart controller is not configured",
                "repository",
            ),
            (
                ApplicationUpgradeError::NotFound(journal_not_found()),
                "application upgrade journal 'journal.json' was not found",
                "not_found",
            ),
        ] {
            let round_tripped = map_updater_error(to_updater_error(error));
            assert_eq!(round_tripped.to_string(), told);
            assert_eq!(round_tripped.code(), code);
        }
    }

    #[test]
    fn a_server_error_of_a_release_host_is_that_host_being_down() {
        for host in RELEASE_HOSTS {
            for status in [500, 502, 504] {
                let url = format!("https://{host}/releases/manifest.json");
                for fault in fetch_faults(status, &url) {
                    let error = map_fetch_error(application_updater::Error::Repository(fault));
                    assert!(
                        matches!(error, ApplicationUpgradeError::ReleaseHostUnavailable(_)),
                        "{error}"
                    );
                    assert_eq!(
                        ApplicationUpgradeFailure::from(&error),
                        ApplicationUpgradeFailure::ReleaseHostUnavailable
                    );
                    assert_eq!(error.code(), "repository");
                }
            }
        }
        for (status, url) in [
            (404, "https://github.com/releases/manifest.json"),
            (429, "https://github.com/releases/manifest.json"),
            (504, "https://example.invalid/manifest.json"),
            (504, "https://github.com.example.invalid/manifest.json"),
            (504, "https://github.com:8443/manifest.json"),
            (504, "http://github.com/manifest.json"),
        ] {
            for fault in fetch_faults(status, url) {
                let error = map_fetch_error(application_updater::Error::Repository(fault));
                assert!(
                    matches!(
                        error,
                        ApplicationUpgradeError::Repository(UpgradeFault::Updater(_))
                    ),
                    "{error}"
                );
                assert_eq!(
                    ApplicationUpgradeFailure::from(&error),
                    ApplicationUpgradeFailure::Other
                );
            }
        }
        // No request was refused here.
        let error = map_fetch_error(application_updater::Error::Repository(
            RepositoryFault::WriteStagingFile(std::io::ErrorKind::StorageFull.into()),
        ));
        assert_eq!(
            ApplicationUpgradeFailure::from(&error),
            ApplicationUpgradeFailure::Other
        );
    }

    #[test]
    fn a_failed_fetch_is_told_with_its_answer_and_address() {
        let url = "https://github.com/releases/manifest.json";
        let told =
            |fault| map_fetch_error(application_updater::Error::Repository(fault)).to_string();
        let [manifest, artifact] = fetch_faults(504, url);
        assert_eq!(
            told(manifest),
            "failed to fetch v2 upgrade manifest: HTTP status server error (504 Gateway Timeout) for url (https://github.com/releases/manifest.json)"
        );
        assert_eq!(
            told(artifact),
            "failed to download upgrade artifact: HTTP status server error (504 Gateway Timeout) for url (https://github.com/releases/manifest.json)"
        );
        let [manifest, _] = fetch_faults(404, url);
        assert_eq!(
            told(manifest),
            "failed to fetch v2 upgrade manifest: HTTP status client error (404 Not Found) for url (https://github.com/releases/manifest.json)"
        );
    }

    #[test]
    fn core_errors_map_onto_the_same_upgrade_variants() {
        let refused = map_updater_error(application_updater::Error::Validation(
            ValidationFault::ArtifactHashMismatch,
        ));
        assert!(matches!(
            refused,
            ApplicationUpgradeError::Validation(UpgradeRefusal::Updater(
                ValidationFault::ArtifactHashMismatch
            ))
        ));
        assert_eq!(
            refused.to_string(),
            "upgrade artifact BLAKE3 hash does not match the manifest"
        );
        assert_eq!(refused.code(), "validation");

        let failed = map_updater_error(application_updater::Error::Repository(
            RepositoryFault::JournalHasNoParent,
        ));
        assert!(matches!(
            failed,
            ApplicationUpgradeError::Repository(UpgradeFault::Updater(
                RepositoryFault::JournalHasNoParent
            ))
        ));
        assert_eq!(
            failed.to_string(),
            "application upgrade journal path has no parent directory"
        );
        assert_eq!(failed.code(), "repository");

        let missing = map_updater_error(application_updater::Error::NotFound(journal_not_found()));
        assert!(matches!(
            &missing,
            ApplicationUpgradeError::NotFound(fault) if *fault == journal_not_found()
        ));
        assert_eq!(
            missing.to_string(),
            "application upgrade journal 'journal.json' was not found"
        );
        assert_eq!(missing.code(), "not_found");
    }

    #[test]
    fn a_journal_phase_is_refused_by_its_word() {
        for (phase, told) in [
            (
                Tolerant::Known(ApplicationUpgradePhase::AwaitingElevation),
                "unsupported application upgrade journal phase 'awaiting_elevation'",
            ),
            (
                Tolerant::Unknown("sideways".to_string()),
                "unsupported application upgrade journal phase 'sideways'",
            ),
        ] {
            assert_eq!(UpgradeRefusal::JournalPhase(phase).to_string(), told);
        }
    }
}
