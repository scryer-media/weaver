// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The private window class and messages the Windows tray listens on.
//
// Compiled into both `weaver.exe` and `weaver-tray.exe`, which must agree on
// every value here or the server cannot reach its own supervisor. Each binary
// uses a different subset of the contract.
#![allow(
    dead_code,
    reason = "weaver.exe and weaver-tray.exe each use a subset of this shared contract"
)]

use windows_sys::Win32::UI::WindowsAndMessaging::WM_APP;

// Registered by the tray, and the only handle another process has on it.
// `FindWindowW` is session-local, so a lookup by this name finds the tray
// belonging to the same signed-in user and no other.
pub(crate) const CLASS_NAME: &str = "ScryerMedia.Weaver.Desktop.v1.Tray";

// Shell notification-icon callback.
pub(crate) const TRAY_CALLBACK_MESSAGE: u32 = WM_APP + 1;
// A second tray invocation asking the owning instance to open the UI.
pub(crate) const OPEN_WINDOW_MESSAGE: u32 = WM_APP + 2;
// `--shutdown` asking the owning instance to exit.
pub(crate) const SHUTDOWN_MESSAGE: u32 = WM_APP + 3;
// Posted by the server once its own graceful teardown is complete. The tray
// owns the relaunch because it owns the server process as a child; a server
// that started its own replacement would leave the tray supervising a
// process it did not start.
pub(crate) const RESTART_MESSAGE: u32 = WM_APP + 4;
// Posted by the tray to itself when WebView2 could not be started, so the
// failure is handled from the message loop rather than from inside a WebView2
// callback that has no access to the tray's state. `weaver.exe` never posts
// it; it lives here so every `WM_APP` offset the tray answers on is assigned
// in one place and cannot be reused by accident.
pub(crate) const WEBVIEW_FAILED_MESSAGE: u32 = WM_APP + 5;
// Posted by the tray to itself when files or links are waiting to be read and
// handed to the page.
pub(crate) const OPEN_FILES_MESSAGE: u32 = WM_APP + 6;
// Posted by the tray to itself for what its page said, or for a navigation
// that leaves the page not yet listening. `wparam` is the tray's page signal.
pub(crate) const PAGE_SIGNAL_MESSAGE: u32 = WM_APP + 7;

// The `WM_COPYDATA` data id of a `.nzb` or `.torrent` path or `magnet:` link
// a second `weaver-tray.exe --open` sends to the running tray. Any other id is
// refused.
pub(crate) const OPEN_FILE_COPYDATA_ID: usize = 0x5765_4F70;
