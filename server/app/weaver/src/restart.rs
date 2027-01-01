// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Replacing the running Weaver process with a fresh one.
//
// Every mechanism here runs AFTER the serve loop's graceful teardown: the
// Unix path replaces the process image, which runs no destructors, and both
// Windows paths hand the listening port to a process that is about to bind
// it. The capability rules themselves live in `weaver-server-core` so the
// REST and GraphQL surfaces answer from the same function this does.

use std::path::{Path, PathBuf};

use crate::desktop_proof::{ProofFault, ProofSecret};
use tracing::{error, info};
use weaver_server_core::runtime::restart::{
    RestartRefused, current_restart_capability, resolvable_executable,
};

// Why this process was not replaced.
#[derive(Debug)]
pub(crate) enum RestartFault {
    Refused(RestartRefused),
    NoExecutable,
    Desktop(ProofFault),
    #[cfg(unix)]
    NotExecuted {
        executable: PathBuf,
        error: std::io::Error,
    },
    #[cfg(windows)]
    NotStarted {
        executable: PathBuf,
        error: std::io::Error,
    },
}

impl std::fmt::Display for RestartFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(reason) => write!(f, "{reason}"),
            Self::NoExecutable => f.write_str(
                "Weaver cannot find its own program file, so it cannot start itself again",
            ),
            Self::Desktop(fault) => write!(f, "{fault}"),
            #[cfg(unix)]
            Self::NotExecuted { executable, error } => {
                write!(f, "failed to re-execute {}: {error}", executable.display())
            }
            #[cfg(windows)]
            Self::NotStarted { executable, error } => {
                write!(f, "failed to start {}: {error}", executable.display())
            }
        }
    }
}

impl std::error::Error for RestartFault {}

// Restart this process, or explain why the restart was refused.
//
// The capability is settled again here rather than trusted from whenever the
// button was rendered: the deployment cannot change under a running process,
// but the program file can — an upgrade may have replaced or removed it.
//
// `desktop_secret` goes to the next process, so the desktop app that started
// this one still knows it.
pub(crate) fn restart_now(
    desktop_secret: Option<&ProofSecret>,
    drain_logs: impl FnOnce(),
) -> Result<(), RestartFault> {
    if let Some(reason) = current_restart_capability().refused {
        error!(%reason, "refusing to restart Weaver");
        return Err(RestartFault::Refused(reason));
    }
    let executable = resolvable_executable().ok_or(RestartFault::NoExecutable)?;

    info!(executable = %executable.display(), "restarting Weaver");
    drain_logs();
    restart_process(&executable, desktop_secret).inspect_err(|error| {
        // The file sink is stopped: this must survive through the supervisor's
        // stderr capture (or the native service's stderr), even with RUST_LOG=off.
        eprintln!("Weaver restart failed: {error}");
    })
}

// Re-exec in place. The PID is preserved, so a systemd unit or a launchd job
// sees no exit and cannot race a second copy into existence — which is why
// this is the right primitive for every native Unix install, service-managed
// or not. Returns only on failure.
#[cfg(unix)]
fn restart_process(
    executable: &Path,
    desktop_secret: Option<&ProofSecret>,
) -> Result<(), RestartFault> {
    use std::os::unix::process::CommandExt;

    let mut arguments = std::env::args_os();
    // argv[0] is passed through verbatim: a process that renamed itself, or was
    // started through a symlink, must come back looking the same.
    let program_name = arguments
        .next()
        .unwrap_or_else(|| executable.as_os_str().to_os_string());
    let mut command = std::process::Command::new(executable);
    // This process has read its own standard input dry.
    if let Some(secret) = desktop_secret {
        secret
            .hand_to(&mut command)
            .map_err(RestartFault::Desktop)?;
    }
    // The Android app's pipes are this process's stdin and stdout, and stay
    // so across the exec; what the app last said of the network is carried.
    #[cfg(target_os = "android")]
    crate::android_host::carry_across_exec(&mut command);
    let error = command.arg0(program_name).args(arguments).exec();
    #[cfg(target_os = "android")]
    crate::android_host::exec_failed();

    error!(%error, executable = %executable.display(), "failed to re-execute Weaver");
    Err(RestartFault::NotExecuted {
        executable: executable.to_path_buf(),
        error,
    })
}

// Windows has no exec. Either the tray supervises this process and owns the
// relaunch, or nothing does and the process starts its own replacement.
#[cfg(windows)]
fn restart_process(
    executable: &Path,
    desktop_secret: Option<&ProofSecret>,
) -> Result<(), RestartFault> {
    if post_tray_restart() {
        eprintln!("handed the restart to the Weaver tray");
        return Ok(());
    }
    spawn_replacement(executable, desktop_secret)
}

// Ask the tray to restart the server it owns. False when no tray is running
// in this session, or when the message could not be delivered — either way
// the caller falls back to starting the replacement itself.
#[cfg(windows)]
fn post_tray_restart() -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::UI::WindowsAndMessaging::{FindWindowW, PostMessageW};

    let class_name: Vec<u16> = std::ffi::OsStr::new(crate::tray_ipc::CLASS_NAME)
        .encode_wide()
        .chain(Some(0))
        .collect();
    // SAFETY: The class name is a valid nul-terminated UTF-16 string.
    let window = unsafe { FindWindowW(class_name.as_ptr(), std::ptr::null()) };
    if window.is_null() {
        return false;
    }
    // SAFETY: The target is a same-session Weaver tray window identified by its private class.
    if unsafe { PostMessageW(window, crate::tray_ipc::RESTART_MESSAGE, 0, 0) } == 0 {
        eprintln!(
            "failed to ask the Weaver tray to restart the server: {}",
            std::io::Error::last_os_error()
        );
        return false;
    }
    true
}

// Start a detached replacement that outlives this process. The teardown that
// ran before this released the listening socket, so the replacement can bind
// the same port while this process is still exiting.
#[cfg(windows)]
fn spawn_replacement(
    executable: &Path,
    desktop_secret: Option<&ProofSecret>,
) -> Result<(), RestartFault> {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::Threading::{CREATE_NEW_PROCESS_GROUP, DETACHED_PROCESS};

    let mut command = std::process::Command::new(executable);
    if let Some(secret) = desktop_secret {
        secret
            .hand_to(&mut command)
            .map_err(RestartFault::Desktop)?;
    }
    let child = command
        .args(std::env::args_os().skip(1))
        .creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP)
        .spawn()
        .map_err(|error| RestartFault::NotStarted {
            executable: executable.to_path_buf(),
            error,
        })?;

    eprintln!(
        "started the replacement Weaver process (pid {})",
        child.id()
    );
    Ok(())
}
