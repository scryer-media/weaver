// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The Python and Go toolchains Weaver installs for scripts. Every request
// answers at once: the downloads and checks run behind it.

use graphql_turbo::{Context, Enum, InputObject, Object, Result, SimpleObject};
use jiff::Timestamp;
use weaver_server_core::script_runtimes as core;

use weaver_server_api_core::auth::{AdminGuard, graphql_error};
use weaver_server_api_core::observability::state_error;
use weaver_server_api_core::refusal_code::RefusalCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "ScriptRuntimeName")]
pub enum ScriptRuntimeName {
    Python,
    Go,
}

impl From<core::Runtime> for ScriptRuntimeName {
    fn from(runtime: core::Runtime) -> Self {
        match runtime {
            core::Runtime::Python => Self::Python,
            core::Runtime::Go => Self::Go,
        }
    }
}

impl From<ScriptRuntimeName> for core::Runtime {
    fn from(runtime: ScriptRuntimeName) -> Self {
        match runtime {
            ScriptRuntimeName::Python => Self::Python,
            ScriptRuntimeName::Go => Self::Go,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum ScriptRuntimeState {
    /// Weaver installs toolchains in a Linux container only.
    Unsupported,
    /// There is no build for this machine.
    Unavailable,
    NotInstalled,
    Installing,
    Installed,
    /// The last install or upgrade failed. A toolchain installed before it
    /// is still in use, and `version` names it.
    Failed,
}

/// Where the line of the installed version stands with its publisher.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum ScriptRuntimeLineState {
    /// No listing has been read since Weaver started.
    Unchecked,
    /// The line still gets versions.
    Listed,
    /// The publisher no longer lists the line, so it gets no safe update.
    NoLongerListed,
}

impl From<core::LineStatus> for ScriptRuntimeLineState {
    fn from(status: core::LineStatus) -> Self {
        match status {
            core::LineStatus::Unchecked => Self::Unchecked,
            core::LineStatus::Listed => Self::Listed,
            core::LineStatus::NoLongerListed => Self::NoLongerListed,
        }
    }
}

/// Why an install or a check failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum ScriptRuntimeErrorCode {
    /// The request did not get through on the default outbound route.
    RouteFailed,
    /// The download host answered with an HTTP error.
    HttpStatus,
    /// The answer was larger than Weaver takes.
    TooLarge,
    /// The transfer broke off.
    BrokenOff,
    /// The transfer stood still.
    Stalled,
    /// The version listing is not in a form Weaver reads.
    ListingUnreadable,
    /// The version listing has no stable version for this machine.
    NoRelease,
    /// The version listing has no version of the line asked for.
    LineNotListed,
    /// The archive is not of the length it should be.
    LengthMismatch,
    /// The archive does not match its published SHA-256.
    HashMismatch,
    /// The archive holds something that is not unpacked.
    ArchiveUnsafe,
    /// The archive could not be read.
    ArchiveUnreadable,
    /// The data folder could not be written.
    DiskFailed,
}

impl From<core::FetchError> for ScriptRuntimeErrorCode {
    fn from(error: core::FetchError) -> Self {
        match error {
            core::FetchError::Route(_) => Self::RouteFailed,
            core::FetchError::Status(_) => Self::HttpStatus,
            core::FetchError::TooLarge { .. } => Self::TooLarge,
            core::FetchError::Broken => Self::BrokenOff,
            core::FetchError::Stalled => Self::Stalled,
        }
    }
}

impl From<core::ListingError> for ScriptRuntimeErrorCode {
    fn from(error: core::ListingError) -> Self {
        match error {
            core::ListingError::Fetch(error) => error.into(),
            core::ListingError::Malformed | core::ListingError::UnknownFormat(_) => {
                Self::ListingUnreadable
            }
            core::ListingError::NoRelease => Self::NoRelease,
            core::ListingError::LineNotListed(_) => Self::LineNotListed,
        }
    }
}

impl From<core::InstallError> for ScriptRuntimeErrorCode {
    fn from(error: core::InstallError) -> Self {
        match error {
            core::InstallError::Listing(error) => error.into(),
            core::InstallError::Fetch(error) => error.into(),
            core::InstallError::LengthMismatch { .. } => Self::LengthMismatch,
            core::InstallError::HashMismatch => Self::HashMismatch,
            core::InstallError::ArchiveUnsafe(_) => Self::ArchiveUnsafe,
            core::InstallError::ArchiveUnreadable => Self::ArchiveUnreadable,
            core::InstallError::Disk(_) => Self::DiskFailed,
        }
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct ScriptRuntimeError {
    pub code: ScriptRuntimeErrorCode,
    pub message: String,
}

impl ScriptRuntimeError {
    fn of<E: Copy + std::fmt::Display + Into<ScriptRuntimeErrorCode>>(error: E) -> Self {
        Self {
            code: error.into(),
            message: error.to_string(),
        }
    }
}

/// A `major.minor` line of versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject, InputObject)]
#[graphql(input_name = "ScriptRuntimeLineInput")]
pub struct ScriptRuntimeLine {
    pub major: u32,
    pub minor: u32,
}

impl From<core::Line> for ScriptRuntimeLine {
    fn from(line: core::Line) -> Self {
        Self {
            major: line.major,
            minor: line.minor,
        }
    }
}

impl From<ScriptRuntimeLine> for core::Line {
    fn from(line: ScriptRuntimeLine) -> Self {
        Self {
            major: line.major,
            minor: line.minor,
        }
    }
}

/// A line that can be installed.
#[derive(Clone, Debug, SimpleObject)]
pub struct ScriptRuntimeOffer {
    pub line: ScriptRuntimeLine,
    /// Its newest version.
    pub version: String,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct ScriptRuntime {
    pub runtime: ScriptRuntimeName,
    pub state: ScriptRuntimeState,
    /// The version scripts run on, during an install or upgrade too.
    pub version: Option<String>,
    /// Where the line of `version` stands. Null without one.
    pub line_state: Option<ScriptRuntimeLineState>,
    /// Bytes downloaded, while installing.
    pub received: Option<u64>,
    /// Bytes to download, while installing, once known.
    pub total: Option<u64>,
    /// Why the last install or upgrade failed.
    pub error: Option<ScriptRuntimeError>,
    /// Whether Weaver installs a later patch of the installed line by itself.
    pub auto_update: bool,
    /// The newest version of the installed line, when newer than the installed one.
    pub available_safe: Option<String>,
    /// The newest version of a later line, which may break scripts. Only ever
    /// installed when asked for.
    pub available_unsafe: Option<String>,
    /// The lines the last check found, newest first. Empty until a check.
    pub offered: Vec<ScriptRuntimeOffer>,
    /// Whether a check runs now.
    pub checking: bool,
    /// When the last check ended.
    pub checked_at: Option<Timestamp>,
    /// Why the last check failed. What an earlier one found still stands.
    pub check_error: Option<ScriptRuntimeError>,
}

impl From<core::RuntimeStatus> for ScriptRuntime {
    fn from(status: core::RuntimeStatus) -> Self {
        let (mut received, mut total, mut error) = (None, None, None);
        let state = match status.state {
            core::RuntimeState::Unsupported => ScriptRuntimeState::Unsupported,
            core::RuntimeState::Unavailable => ScriptRuntimeState::Unavailable,
            core::RuntimeState::NotInstalled => ScriptRuntimeState::NotInstalled,
            core::RuntimeState::Installing {
                received: so_far,
                total: all,
            } => {
                received = Some(so_far);
                total = (all > 0).then_some(all);
                ScriptRuntimeState::Installing
            }
            core::RuntimeState::Installed { .. } => ScriptRuntimeState::Installed,
            core::RuntimeState::Failed(cause) => {
                error = Some(ScriptRuntimeError::of(cause));
                ScriptRuntimeState::Failed
            }
        };
        let text = |version: Option<core::Version>| version.map(|version| version.to_string());
        Self {
            runtime: status.runtime.into(),
            state,
            version: text(status.installed),
            line_state: status.line.map(Into::into),
            received,
            total,
            error,
            auto_update: status.auto_update,
            available_safe: text(status.available_safe),
            available_unsafe: text(status.available_unsafe),
            offered: status
                .offered
                .into_iter()
                .map(|version| ScriptRuntimeOffer {
                    line: version.line().into(),
                    version: version.to_string(),
                })
                .collect(),
            checking: status.checking,
            checked_at: status
                .checked_at
                .and_then(|at| Timestamp::try_from(at).ok()),
            check_error: status.check_error.map(ScriptRuntimeError::of),
        }
    }
}

fn refused(refusal: core::RuntimeRefusal) -> graphql_turbo::Error {
    let message = refusal.to_string();
    let code = match refusal {
        core::RuntimeRefusal::Unsupported => RefusalCode::ScriptRuntimeUnsupported,
        core::RuntimeRefusal::NotInContainer => RefusalCode::ScriptRuntimeNotInContainer,
        core::RuntimeRefusal::Unavailable => RefusalCode::ScriptRuntimeUnavailable,
        core::RuntimeRefusal::Busy => RefusalCode::ScriptRuntimeBusy,
        core::RuntimeRefusal::AlreadyInstalled => RefusalCode::ScriptRuntimeAlreadyInstalled,
        core::RuntimeRefusal::NotInstalled => RefusalCode::ScriptRuntimeNotInstalled,
        core::RuntimeRefusal::NotReported(_) => RefusalCode::ScriptRuntimeVersionNotReported,
        core::RuntimeRefusal::LineNotOffered(_) => RefusalCode::ScriptRuntimeLineNotOffered,
        core::RuntimeRefusal::Disk(_) => RefusalCode::ScriptRuntimeDiskFailed,
        core::RuntimeRefusal::Storage(error) => return state_error(error),
    };
    graphql_error(code, message)
}

fn service<'a>(ctx: &'a Context<'_>) -> Result<&'a core::ScriptRuntimes> {
    ctx.data_unchecked::<Option<core::ScriptRuntimes>>()
        .as_ref()
        .ok_or_else(|| refused(core::RuntimeRefusal::Unsupported))
}

fn listed(service: &core::ScriptRuntimes) -> Vec<ScriptRuntime> {
    service.states().into_iter().map(Into::into).collect()
}

#[derive(Default)]
pub struct ScriptRuntimesQuery;

#[Object]
impl ScriptRuntimesQuery {
    /// The Python and Go toolchains Weaver can install for scripts, and what
    /// the last check found. Contacts nobody.
    #[graphql(guard = "AdminGuard")]
    async fn script_runtimes(&self, ctx: &Context<'_>) -> Result<Vec<ScriptRuntime>> {
        service(ctx).map(listed)
    }
}

#[derive(Default)]
pub struct ScriptRuntimesMutation;

#[Object]
impl ScriptRuntimesMutation {
    /// Download and install a toolchain, and return at once. Without a line
    /// it is the newest stable version.
    #[graphql(guard = "AdminGuard")]
    async fn install_script_runtime(
        &self,
        ctx: &Context<'_>,
        runtime: ScriptRuntimeName,
        line: Option<ScriptRuntimeLine>,
    ) -> Result<Vec<ScriptRuntime>> {
        let service = service(ctx)?;
        service
            .install(runtime.into(), line.map(Into::into))
            .map_err(refused)?;
        Ok(listed(service))
    }

    /// Install a version the last check reported beside the one in use, and
    /// return at once. Scripts that start once it is installed use it.
    #[graphql(guard = "AdminGuard")]
    async fn upgrade_script_runtime(
        &self,
        ctx: &Context<'_>,
        runtime: ScriptRuntimeName,
        version: String,
    ) -> Result<Vec<ScriptRuntime>> {
        let service = service(ctx)?;
        let version = version.parse().map_err(|_| {
            graphql_error(
                RefusalCode::ScriptRuntimeVersionInvalid,
                "a version is three numbers, such as 1.27.5",
            )
        })?;
        service.upgrade(runtime.into(), version).map_err(refused)?;
        Ok(listed(service))
    }

    /// Choose whether Weaver installs a later patch of the installed line by
    /// itself. A later line is only ever reported.
    #[graphql(guard = "AdminGuard")]
    async fn set_script_runtime_auto_update(
        &self,
        ctx: &Context<'_>,
        runtime: ScriptRuntimeName,
        enabled: bool,
    ) -> Result<Vec<ScriptRuntime>> {
        let service = service(ctx)?;
        service
            .set_auto_update(runtime.into(), enabled)
            .await
            .map_err(refused)?;
        Ok(listed(service))
    }

    /// Ask which versions there are, and return at once: of `runtime`,
    /// installed or not, or without it of every installed toolchain.
    #[graphql(guard = "AdminGuard")]
    async fn check_script_runtimes(
        &self,
        ctx: &Context<'_>,
        runtime: Option<ScriptRuntimeName>,
    ) -> Result<Vec<ScriptRuntime>> {
        let service = service(ctx)?;
        service
            .request_check(runtime.map(Into::into))
            .map_err(refused)?;
        Ok(listed(service))
    }

    /// Take an installed toolchain out of use at once. Its files are deleted
    /// when Weaver next starts, so a script running on it can finish.
    #[graphql(guard = "AdminGuard")]
    async fn remove_script_runtime(
        &self,
        ctx: &Context<'_>,
        runtime: ScriptRuntimeName,
    ) -> Result<Vec<ScriptRuntime>> {
        let service = service(ctx)?;
        service.remove(runtime.into()).await.map_err(refused)?;
        Ok(listed(service))
    }
}
