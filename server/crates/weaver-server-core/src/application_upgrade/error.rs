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

use weaver_server_base::closed_words::closed_words;

use crate::jobs::stored_word::ClosedWord;

// Why an in-application upgrade could not proceed.
#[derive(Debug, thiserror::Error)]
pub enum ApplicationUpgradeError {
    // The request, the manifest or the installation is not acceptable. Maps to
    // a client error on the API surface.
    #[error("{0}")]
    Validation(String),
    // The machine, the network or the filesystem let us down.
    #[error("{0}")]
    Repository(String),
    // The host the releases are on answered with a server error.
    #[error("{0}")]
    ReleaseHostUnavailable(String),
    // A release asset or a run that should exist does not.
    #[error("{0}")]
    NotFound(String),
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
        application_updater::Error::Validation(message) => {
            ApplicationUpgradeError::Validation(message)
        }
        application_updater::Error::Repository(message) => {
            ApplicationUpgradeError::Repository(message)
        }
        application_updater::Error::NotFound(message) => ApplicationUpgradeError::NotFound(message),
        application_updater::Error::Host(host) => {
            match host.downcast::<ApplicationUpgradeError>() {
                Ok(error) => *error,
                Err(error) => ApplicationUpgradeError::Repository(error.to_string()),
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

// [`map_updater_error`] for a fetch from the release host. The shared core
// hands on what a request failed of as text alone, so that text is read here,
// once: a 5xx answer of a release host is that host being down.
pub(super) fn map_fetch_error(error: application_updater::Error) -> ApplicationUpgradeError {
    match map_updater_error(error) {
        ApplicationUpgradeError::Repository(message) if names_a_release_host_outage(&message) => {
            ApplicationUpgradeError::ReleaseHostUnavailable(message)
        }
        error => error,
    }
}

fn names_a_release_host_outage(message: &str) -> bool {
    let server_error = message
        .split("HTTP status server error (")
        .skip(1)
        .any(|rest| {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            digits == 3 && rest.starts_with('5')
        });
    server_error
        && message.split("https://").skip(1).any(|rest| {
            RELEASE_HOSTS.iter().any(|host| {
                rest.strip_prefix(host)
                    .is_some_and(|rest| rest.starts_with(['/', ')']))
            })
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
    use super::*;

    #[test]
    fn host_errors_round_trip_through_the_shared_core_unchanged() {
        for error in [
            ApplicationUpgradeError::Validation("nope".to_string()),
            ApplicationUpgradeError::Repository("disk".to_string()),
            ApplicationUpgradeError::NotFound("gone".to_string()),
        ] {
            let expected = error.to_string();
            let expected_code = error.code();
            let round_tripped = map_updater_error(to_updater_error(error));
            assert_eq!(round_tripped.to_string(), expected);
            assert_eq!(round_tripped.code(), expected_code);
        }
    }

    #[test]
    fn a_server_error_of_a_release_host_is_that_host_being_down() {
        let of = |message: String| {
            ApplicationUpgradeFailure::from(&map_fetch_error(
                application_updater::Error::Repository(message),
            ))
        };
        for host in RELEASE_HOSTS {
            for status in [
                "500 Internal Server Error",
                "502 Bad Gateway",
                "504 Gateway Timeout",
            ] {
                assert_eq!(
                    of(format!(
                        "failed to fetch v2 upgrade manifest: HTTP status server error ({status}) for url (https://{host}/releases/manifest.json)"
                    )),
                    ApplicationUpgradeFailure::ReleaseHostUnavailable
                );
            }
        }
        for message in [
            "not enough disk space",
            "HTTP status client error (404 Not Found) (https://github.com/releases/manifest.json)",
            "HTTP status client error (429 Too Many Requests) (https://github.com/releases/manifest.json)",
            "HTTP status server error (504 Gateway Timeout) (https://example.invalid/manifest.json)",
            "HTTP status server error (504 Gateway Timeout) (https://github.com.example.invalid/manifest.json)",
        ] {
            assert_eq!(
                of(message.to_string()),
                ApplicationUpgradeFailure::Other,
                "{message}"
            );
        }
    }

    #[test]
    fn core_errors_map_onto_the_same_upgrade_variants() {
        assert!(matches!(
            map_updater_error(application_updater::Error::Validation("v".to_string())),
            ApplicationUpgradeError::Validation(message) if message == "v"
        ));
        assert!(matches!(
            map_updater_error(application_updater::Error::Repository("r".to_string())),
            ApplicationUpgradeError::Repository(message) if message == "r"
        ));
        assert!(matches!(
            map_updater_error(application_updater::Error::NotFound("n".to_string())),
            ApplicationUpgradeError::NotFound(message) if message == "n"
        ));
    }
}
