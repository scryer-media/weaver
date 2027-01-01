// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What goes wrong in the desktop wrapper, one variant per cause.
//
// The text is made here and read only where it is shown or logged.
#![allow(
    dead_code,
    reason = "the Windows and macOS wrappers each raise a subset of these"
)]

use std::ffi::OsString;
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;

use weaver_server_core::runtime::log_file::LogPolicyFault;
use weaver_server_disk::store::{DiskError, Location};

use crate::desktop_proof::ProofFault;
use crate::open_files::OPEN_ARGUMENT;
use crate::shared::{SERVER_EXECUTABLE, WRAPPER_EXECUTABLE, app_origin};

#[cfg(windows)]
const PROFILE_ROOT_VARIABLE: &str = "LOCALAPPDATA";
#[cfg(not(windows))]
const PROFILE_ROOT_VARIABLE: &str = "HOME";

// The steps the operating system can fail.
#[derive(Debug)]
pub(crate) enum OsStep {
    CheckServer,
    StartServer(PathBuf),
    StopServer,
    AwaitServerExit,
    ResolveWrapper,
    Relaunch(PathBuf),
    BindSmokeServer,
    ReadSmokePort,
    TakeInstanceLock(Location),
    // The label of what was to be opened, never a link.
    ResolveOpenTarget(String),
    CreateInstanceMutex,
    SignalInstance,
    RegisterTrayClass,
    CreateTrayWindow,
    ReceiveMessage,
    LoadIcon,
    AddIcon,
    RegisterAppClass,
    CreateAppWindow,
    RegisterFlyoutClass,
    CreateFlyoutWindow,
    CreateMenu,
    AddMenuItem,
    ReadCursor,
    CreateJob,
    LimitJob,
    // The process id of the server.
    JoinJob(u32),
}

impl fmt::Display for OsStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CheckServer => f.write_str("failed to check Weaver server status"),
            Self::StartServer(server) => {
                write!(f, "failed to start Weaver from {}", server.display())
            }
            Self::StopServer => f.write_str("failed to stop Weaver server"),
            Self::AwaitServerExit => f.write_str("failed to wait for Weaver server exit"),
            Self::ResolveWrapper => write!(f, "failed to resolve {WRAPPER_EXECUTABLE} path"),
            Self::Relaunch(bundle) => write!(f, "failed to relaunch {}", bundle.display()),
            Self::BindSmokeServer => f.write_str("failed to bind the smoke test HTTP server"),
            Self::ReadSmokePort => f.write_str("failed to read the smoke test HTTP server port"),
            Self::TakeInstanceLock(at) => {
                write!(f, "failed to take the Weaver instance lock at {at}")
            }
            Self::ResolveOpenTarget(label) => write!(f, "could not open {label}"),
            Self::CreateInstanceMutex => f.write_str("failed to create Weaver tray instance mutex"),
            Self::SignalInstance => f.write_str("failed to signal existing Weaver tray instance"),
            Self::RegisterTrayClass => f.write_str("failed to register Weaver tray window class"),
            Self::CreateTrayWindow => f.write_str("failed to create Weaver tray window"),
            Self::ReceiveMessage => f.write_str("failed to receive Weaver tray message"),
            Self::LoadIcon => f.write_str("failed to load Weaver tray icon"),
            Self::AddIcon => f.write_str("failed to add Weaver tray icon"),
            Self::RegisterAppClass => f.write_str("failed to register the Weaver app window class"),
            Self::CreateAppWindow => f.write_str("failed to create the Weaver app window"),
            Self::RegisterFlyoutClass => {
                f.write_str("failed to register the Weaver flyout window class")
            }
            Self::CreateFlyoutWindow => f.write_str("failed to create the Weaver flyout window"),
            Self::CreateMenu => f.write_str("failed to create Weaver tray menu"),
            Self::AddMenuItem => f.write_str("failed to add Weaver tray menu item"),
            Self::ReadCursor => f.write_str("failed to get cursor position for Weaver tray menu"),
            Self::CreateJob => f.write_str("failed to create the server's job object"),
            Self::LimitJob => f.write_str("failed to make the server's job kill on close"),
            Self::JoinJob(pid) => {
                write!(f, "failed to put the server (pid {pid}) in the tray's job")
            }
        }
    }
}

// The steps the disk can fail.
#[derive(Debug)]
pub(crate) enum DiskStep {
    CreateProfile(PathBuf),
    OpenInstanceLock(Location),
    CreateWebviewProfile(PathBuf),
    ReadProfile(Location),
    RemoveProfileEntry(Location),
}

impl fmt::Display for DiskStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateProfile(profile) => write!(
                f,
                "failed to create Weaver desktop profile at {}",
                profile.display()
            ),
            Self::OpenInstanceLock(at) => {
                write!(f, "failed to open the Weaver instance lock at {at}")
            }
            Self::CreateWebviewProfile(folder) => write!(
                f,
                "failed to create the WebView2 profile at {}",
                folder.display()
            ),
            Self::ReadProfile(profile) => write!(f, "cannot read {profile}"),
            Self::RemoveProfileEntry(at) => write!(f, "cannot remove {at}"),
        }
    }
}

// Why the server exited before it served.
#[derive(Debug)]
pub(crate) enum StartFailure {
    // The error line the server logged.
    Logged(String),
    Exited(ExitStatus),
}

impl fmt::Display for StartFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Logged(line) => f.write_str(line),
            Self::Exited(status) => write!(f, "the server exited ({status})"),
        }
    }
}

// Why the setup code was not put on the clipboard.
#[derive(Debug)]
pub(crate) enum ClipboardFault {
    // The variable the system's copy tool is found through.
    SystemRootUnset,
    // The copy tool could not be run or written to.
    Tool(io::Error),
    // The copy tool ran and failed.
    NotCopied,
}

impl fmt::Display for ClipboardFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SystemRootUnset => f.write_str("SystemRoot is unavailable"),
            Self::Tool(error) => write!(f, "{error}"),
            Self::NotCopied => f.write_str("clipboard copy failed"),
        }
    }
}

#[derive(Debug)]
pub(crate) enum TrayError {
    Os {
        step: OsStep,
        error: io::Error,
    },
    Disk {
        step: DiskStep,
        error: DiskError,
    },
    // The variable the per-user data folder is read from.
    ProfileRootUnset,
    UserNameUnset,
    LogPolicy(LogPolicyFault),
    Proof(ProofFault),
    Clipboard(ClipboardFault),
    // The bundle was replaced and the app is about to be opened again.
    RelaunchPending,
    UpdatedAppNotOpened {
        error: Box<TrayError>,
        bundle: PathBuf,
    },
    ServerNotReady {
        port: u16,
    },
    ServerNotStarted {
        reason: StartFailure,
        log_file: PathBuf,
    },
    ServerMissing(PathBuf),
    WrapperWithoutFolder,
    NotMainThread,
    UnknownArgument(OsString),
    // A link may carry a tracker passkey, so none of these holds one.
    MagnetWithoutOpen,
    OpenWithoutTarget,
    OpenWithManyTargets,
    OpenUnsupported,
    // Each holds the label of what was to be opened, never a link.
    OpenTargetTooLong(String),
    OpenTargetRefused(String),
    InstanceWithoutWindow,
    LogFolderNotOpened(PathBuf),
    NotAUrl(String),
    UrlNotOpened(String),
    #[cfg(windows)]
    Startup(crate::windows_startup::StartupFault),
    #[cfg(windows)]
    StillRunning {
        remaining: Vec<u32>,
        install_dir: PathBuf,
    },
    // The folder or address the shell was asked to open.
    ShellRefused {
        target: String,
        code: isize,
    },
    #[cfg(windows)]
    WebviewNotStarted(::windows::core::Error),
    #[cfg(windows)]
    WebviewNotNavigated(::windows::core::Error),
    #[cfg(windows)]
    WebviewFailed(::windows::core::Error),
    #[cfg(windows)]
    WebviewWithoutEnvironment,
    #[cfg(windows)]
    WebviewWithoutController,
}

impl TrayError {
    pub(crate) fn os(step: OsStep, error: io::Error) -> Self {
        Self::Os { step, error }
    }

    // The failure of the system call just made.
    pub(crate) fn last_os(step: OsStep) -> Self {
        Self::os(step, io::Error::last_os_error())
    }

    pub(crate) fn disk(step: DiskStep, error: DiskError) -> Self {
        Self::Disk { step, error }
    }
}

impl From<LogPolicyFault> for TrayError {
    fn from(fault: LogPolicyFault) -> Self {
        Self::LogPolicy(fault)
    }
}

impl From<ProofFault> for TrayError {
    fn from(fault: ProofFault) -> Self {
        Self::Proof(fault)
    }
}

impl From<ClipboardFault> for TrayError {
    fn from(fault: ClipboardFault) -> Self {
        Self::Clipboard(fault)
    }
}

#[cfg(windows)]
impl From<crate::windows_startup::StartupFault> for TrayError {
    fn from(fault: crate::windows_startup::StartupFault) -> Self {
        Self::Startup(fault)
    }
}

impl fmt::Display for TrayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Os { step, error } => write!(f, "{step}: {error}"),
            Self::Disk { step, error } => write!(f, "{step}: {error}"),
            Self::ProfileRootUnset => write!(
                f,
                "{PROFILE_ROOT_VARIABLE} is not set; cannot locate Weaver desktop data"
            ),
            Self::UserNameUnset => {
                f.write_str("USERNAME is not set; cannot scope the Weaver tray instance")
            }
            Self::LogPolicy(fault) => write!(f, "{fault}"),
            Self::Proof(fault) => write!(f, "{fault}"),
            Self::Clipboard(fault) => write!(f, "{fault}"),
            Self::RelaunchPending => f.write_str("Weaver was updated and is reopening to finish."),
            Self::UpdatedAppNotOpened { error, bundle } => write!(
                f,
                "Weaver was updated, but the updated app could not be started: {error}\n\n\
                 Open {} yourself to finish.",
                bundle.display()
            ),
            Self::ServerNotReady { port } => write!(
                f,
                "timed out waiting for Weaver to become ready at {}",
                app_origin(*port)
            ),
            Self::ServerNotStarted { reason, log_file } => write!(
                f,
                "Weaver could not start: {reason}\n\nThe log is at {}",
                log_file.display()
            ),
            Self::ServerMissing(server) => write!(
                f,
                "{SERVER_EXECUTABLE} was not found beside {WRAPPER_EXECUTABLE} at {}",
                server.display()
            ),
            Self::WrapperWithoutFolder => {
                write!(f, "{WRAPPER_EXECUTABLE} has no parent directory")
            }
            Self::NotMainThread => f.write_str("the Weaver wrapper must start on the main thread"),
            Self::UnknownArgument(argument) => write!(
                f,
                "unrecognized weaver-tray argument: {}",
                argument.to_string_lossy()
            ),
            Self::MagnetWithoutOpen => {
                f.write_str("unrecognized weaver-tray argument: a magnet link without --open")
            }
            Self::OpenWithoutTarget => write!(f, "{OPEN_ARGUMENT} needs a file or a magnet link"),
            Self::OpenWithManyTargets => {
                write!(f, "{OPEN_ARGUMENT} takes one file or magnet link")
            }
            Self::OpenUnsupported => write!(
                f,
                "{OPEN_ARGUMENT} takes an .nzb or .torrent file or a magnet link"
            ),
            Self::OpenTargetTooLong(label) => {
                write!(f, "could not open {label}: the path is too long")
            }
            Self::OpenTargetRefused(label) => write!(f, "the running Weaver did not take {label}"),
            Self::InstanceWithoutWindow => f.write_str(
                "another Weaver tray instance is starting but did not create its window",
            ),
            Self::LogFolderNotOpened(logs) => write!(
                f,
                "macOS could not open the Weaver log folder at {}",
                logs.display()
            ),
            Self::NotAUrl(url) => write!(f, "{url} is not a URL macOS can open"),
            Self::UrlNotOpened(url) => write!(f, "macOS could not open {url}"),
            #[cfg(windows)]
            Self::Startup(fault) => write!(f, "{fault}"),
            #[cfg(windows)]
            Self::StillRunning {
                remaining,
                install_dir,
            } => write!(
                f,
                "Weaver processes {remaining:?} in {} are still running after being asked to stop and terminated",
                install_dir.display()
            ),
            Self::ShellRefused { target, code } => write!(
                f,
                "Windows could not open {target}; ShellExecute error {code}"
            ),
            #[cfg(windows)]
            Self::WebviewNotStarted(error) => {
                write!(f, "the WebView2 runtime could not be started: {error}")
            }
            #[cfg(windows)]
            Self::WebviewNotNavigated(error) => {
                write!(f, "WebView2 could not open Weaver: {error}")
            }
            #[cfg(windows)]
            Self::WebviewFailed(error) => write!(f, "WebView2 failed: {error}"),
            #[cfg(windows)]
            Self::WebviewWithoutEnvironment => f.write_str("WebView2 returned no environment"),
            #[cfg(windows)]
            Self::WebviewWithoutController => f.write_str("WebView2 returned no controller"),
        }
    }
}

impl std::error::Error for TrayError {}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{ClipboardFault, OsStep, StartFailure, TrayError};

    #[test]
    fn the_text_names_the_step_and_what_the_system_answered() {
        let error = TrayError::os(
            OsStep::StartServer(PathBuf::from("weaver")),
            std::io::Error::from(std::io::ErrorKind::NotFound),
        );
        assert_eq!(
            error.to_string(),
            "failed to start Weaver from weaver: entity not found"
        );
        assert_eq!(
            TrayError::RelaunchPending.to_string(),
            "Weaver was updated and is reopening to finish."
        );
    }

    #[test]
    fn a_refused_open_names_the_folder() {
        let error = TrayError::ShellRefused {
            target: r"C:\Users\example\Weaver\logs".into(),
            code: 2,
        };
        assert_eq!(
            error.to_string(),
            r"Windows could not open C:\Users\example\Weaver\logs; ShellExecute error 2"
        );
    }

    #[test]
    fn a_clipboard_fault_says_what_failed() {
        let not_found = std::io::Error::from(std::io::ErrorKind::NotFound);
        for (fault, text) in [
            (ClipboardFault::SystemRootUnset, "SystemRoot is unavailable"),
            (ClipboardFault::Tool(not_found), "entity not found"),
            (ClipboardFault::NotCopied, "clipboard copy failed"),
        ] {
            assert_eq!(TrayError::from(fault).to_string(), text);
        }
    }

    #[test]
    fn a_failed_start_carries_the_logged_line_and_the_log() {
        let error = TrayError::ServerNotStarted {
            reason: StartFailure::Logged("the database is locked".into()),
            log_file: PathBuf::from("weaver.log"),
        };
        assert_eq!(
            error.to_string(),
            "Weaver could not start: the database is locked\n\nThe log is at weaver.log"
        );
    }
}
