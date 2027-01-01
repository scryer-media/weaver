// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::{AdminGuard, graphql_error};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::system::types::{DirectoryBrowseResult, UpdateStatus};
use weaver_server_core::operations::CreateDirectoryError;
use weaver_server_disk::store::Location;

#[derive(Default)]
pub struct SystemMutation;

#[Object]
impl SystemMutation {
    #[graphql(guard = "AdminGuard")]
    async fn create_directory(
        &self,
        _ctx: &Context<'_>,
        path: String,
        name: String,
    ) -> Result<DirectoryBrowseResult> {
        let requested_path = path.trim().to_string();
        if requested_path.is_empty() {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                "path must not be empty",
            ));
        }

        let listing = tokio::task::spawn_blocking(move || {
            weaver_server_core::operations::create_directory(
                &Location::from_text(&requested_path),
                &name,
            )
        })
        .await
        .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?
        .map_err(map_create_directory_error)?;

        Ok(listing.into())
    }

    /// Check for a new release now instead of waiting for the next scheduled
    /// check, and return what it found.
    ///
    /// Nothing is fetched while the release API has asked Weaver to back off,
    /// or when checks are turned off; the returned status's `lastError` says
    /// which.
    #[graphql(guard = "AdminGuard")]
    async fn check_for_updates(&self, ctx: &Context<'_>) -> Result<UpdateStatus> {
        let service = ctx.data::<weaver_server_core::update_check::UpdateCheckService>()?;
        Ok(service.check_now().await.into())
    }

    /// Install the release the checker is currently advertising.
    ///
    /// Admin-only, and the input has to echo the notice the UI displayed: the
    /// server installs the release it already found, never one the caller names.
    /// Replace the live log filter with `RUST_LOG`-style directives. Blank
    /// restores the directives the process started with. Not persisted: a
    /// restart comes back up on its startup filter.
    #[graphql(guard = "AdminGuard")]
    async fn set_log_filter(
        &self,
        directives: String,
    ) -> Result<weaver_server_api_types::system::types::LogFilter> {
        use weaver_server_core::runtime::log_filter::{LogFilterError, set_directives};
        set_directives(&directives)
            .map(Into::into)
            .map_err(|error| match error {
                LogFilterError::Invalid(_) => {
                    graphql_error(RefusalCode::InvalidInput, error.to_string())
                }
                LogFilterError::NotInstalled => {
                    graphql_error(RefusalCode::Internal, error.to_string())
                }
            })
    }

    #[graphql(guard = "AdminGuard")]
    async fn start_application_upgrade(
        &self,
        ctx: &Context<'_>,
        input: weaver_server_api_types::system::types::StartApplicationUpgradeInput,
    ) -> Result<weaver_server_api_types::system::types::ApplicationUpgradeStartPayload> {
        let service =
            ctx.data::<weaver_server_core::application_upgrade::ApplicationUpgradeService>()?;
        let run = service
            .start(
                weaver_server_core::application_upgrade::ApplicationUpgradeStartRequest {
                    expected_tag: input.expected_tag,
                    expected_version: input.expected_version,
                },
            )
            .await
            .map_err(map_application_upgrade_error)?;
        Ok(
            weaver_server_api_types::system::types::ApplicationUpgradeStartPayload {
                run: run.into(),
            },
        )
    }
}

// The upgrade's own error codes, kept out of `INTERNAL`: a refusal the operator
// can act on (an ineligible install, a stale notice) must not read as a bug.
fn map_application_upgrade_error(
    error: weaver_server_core::application_upgrade::ApplicationUpgradeError,
) -> graphql_turbo::Error {
    use weaver_server_core::application_upgrade::ApplicationUpgradeError;
    let message = error.to_string();
    match error {
        ApplicationUpgradeError::Validation(_) => graphql_error(RefusalCode::InvalidInput, message),
        ApplicationUpgradeError::NotFound(_) => graphql_error(RefusalCode::NotFound, message),
        ApplicationUpgradeError::Repository(_)
        | ApplicationUpgradeError::ReleaseHostUnavailable(_) => {
            graphql_error(RefusalCode::Internal, message)
        }
    }
}

fn map_create_directory_error(error: CreateDirectoryError) -> graphql_turbo::Error {
    let code = match &error {
        CreateDirectoryError::NameEmpty
        | CreateDirectoryError::NameDots
        | CreateDirectoryError::NameHasSeparator => RefusalCode::InvalidInput,
        CreateDirectoryError::Exists(_) => RefusalCode::Conflict,
        CreateDirectoryError::Parent(_)
        | CreateDirectoryError::NotMade(_)
        | CreateDirectoryError::Listing(_) => RefusalCode::Internal,
    };
    graphql_error(code, error.to_string())
}
