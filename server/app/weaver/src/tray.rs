// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// `weaver-tray`: the desktop wrapper around the Weaver server.
//
// The wrapper is not a second implementation of Weaver. It starts and stops
// the same `weaver` binary that ships beside it, and shows the same web UI a
// browser would — the app window and the browser can be pointed at the same
// running server at the same time. Everything portable about that lives in
// [`shared`]; the platform modules own only the window, the menu, and the
// system integration each platform requires.
#![cfg_attr(windows, windows_subsystem = "windows")]

// The server→wrapper relaunch signal. Both binaries compile the same file, so
// the two halves of the protocol cannot drift apart.
mod bundle_relaunch;

// The proof that the server on the port is the one this wrapper started. Both
// binaries compile the same file, for the same reason.
#[cfg(any(windows, target_os = "macos", test))]
mod desktop_proof;

#[cfg(windows)]
#[path = "tray_ipc.rs"]
mod tray_ipc;

// The startup registration the tray owns and the upgrade helper restores.
#[cfg(windows)]
mod windows_startup;

// Only the desktop platforms link the shared wrapper. It reaches into
// weaver-server-core, and on Linux that drags in C libraries built as GCC LTO
// objects that the no-op binary below never calls; a static link whose LTO
// inputs are all discarded fails outright. Tests still compile it everywhere.
#[cfg(any(windows, target_os = "macos", test))]
#[path = "tray/shared.rs"]
mod shared;

// `.nzb` and `.torrent` files and `magnet:` links the desktop opens Weaver
// with, read and held for the page.
#[cfg(any(windows, target_os = "macos", test))]
#[path = "tray/open_files.rs"]
mod open_files;

// What goes wrong in the wrapper.
#[cfg(any(windows, target_os = "macos", test))]
#[path = "tray/error.rs"]
mod error;

#[cfg(windows)]
#[path = "tray/windows.rs"]
mod windows;

// The server's kill-on-close job and the lookup of the tray port's owner.
#[cfg(windows)]
#[path = "tray/windows_process.rs"]
mod windows_process;

#[cfg(target_os = "macos")]
#[path = "tray/macos.rs"]
mod macos;

#[cfg(windows)]
fn main() {
    if let Err(error) = windows::run() {
        windows::show_error("Weaver", &error.to_string());
        std::process::exit(1);
    }
}

#[cfg(target_os = "macos")]
fn main() {
    if let Err(error) = macos::run() {
        macos::show_error("Weaver", &error.to_string());
        std::process::exit(1);
    }
}

// Linux and the BSDs run Weaver as a service, not as a desktop app, so the
// binary still builds there — the package ships one set of binaries — but it
// has nothing to do.
#[cfg(not(any(windows, target_os = "macos")))]
fn main() {
    eprintln!("weaver-tray is only supported on Windows and macOS");
    std::process::exit(1);
}
