// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The Windows desktop wrapper: a notification-area icon and a WebView2 window.
//
// The tray window itself is invisible and exists only to own the shell icon,
// the popup menu, and the messages `weaver.exe` posts back to its supervisor.
// The app window is separate, created on first use, and hidden rather than
// destroyed when the user closes it — which is what makes reopening instant
// and what keeps the tray alive after the last window is gone.

use std::ffi::c_void;
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use webview2_com::Microsoft::Web::WebView2::Win32::{
    COREWEBVIEW2_KEY_EVENT_KIND, COREWEBVIEW2_KEY_EVENT_KIND_KEY_DOWN,
    COREWEBVIEW2_KEY_EVENT_KIND_SYSTEM_KEY_DOWN, CreateCoreWebView2EnvironmentWithOptions,
    ICoreWebView2, ICoreWebView2Controller, ICoreWebView2EnvironmentOptions,
};
use webview2_com::{
    AcceleratorKeyPressedEventHandler, AddScriptToExecuteOnDocumentCreatedCompletedHandler,
    CoTaskMemPWSTR, CreateCoreWebView2ControllerCompletedHandler,
    CreateCoreWebView2EnvironmentCompletedHandler, NavigationCompletedEventHandler,
    NavigationStartingEventHandler, NewWindowRequestedEventHandler, WebMessageReceivedEventHandler,
};
use windows::Win32::Foundation::{E_POINTER, HWND as ComHwnd, RECT as ComRect};
use windows::Win32::System::Com::{COINIT_APARTMENTTHREADED, CoInitializeEx};
use windows::core::{PCWSTR, PWSTR};
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, HANDLE, HWND, LPARAM, LRESULT, POINT, RECT,
    WPARAM,
};
use windows_sys::Win32::Graphics::Dwm::{
    DWMWA_CAPTION_COLOR, DWMWA_TEXT_COLOR, DWMWA_USE_IMMERSIVE_DARK_MODE,
    DWMWA_WINDOW_CORNER_PREFERENCE, DWMWCP_ROUND, DwmSetWindowAttribute,
};
use windows_sys::Win32::Graphics::Gdi::{
    BeginPaint, BitBlt, CreateCompatibleBitmap, CreateCompatibleDC, CreateFontIndirectW,
    CreateSolidBrush, DT_END_ELLIPSIS, DT_LEFT, DT_NOPREFIX, DT_SINGLELINE, DeleteDC, DeleteObject,
    DrawTextW, EndPaint, FW_BOLD, FillRect, GetMonitorInfoW, GetTextMetricsW, HDC, HFONT,
    InvalidateRect, LOGFONTW, MONITOR_DEFAULTTONEAREST, MONITORINFO, MonitorFromPoint, PAINTSTRUCT,
    SRCCOPY, SelectObject, SetBkMode, SetTextColor, TEXTMETRICW, TRANSPARENT,
};
use windows_sys::Win32::System::DataExchange::COPYDATASTRUCT;
use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
use windows_sys::Win32::System::Recovery::{
    RESTART_NO_CRASH, RESTART_NO_HANG, RegisterApplicationRestart,
};
use windows_sys::Win32::System::Registry::{
    HKEY, HKEY_CURRENT_USER, KEY_QUERY_VALUE, RegCloseKey, RegOpenKeyExW, RegQueryValueExW,
};
use windows_sys::Win32::System::Threading::CreateMutexW;
use windows_sys::Win32::UI::Controls::WM_MOUSELEAVE;
use windows_sys::Win32::UI::HiDpi::{GetDpiForSystem, SystemParametersInfoForDpi};
use windows_sys::Win32::UI::Input::KeyboardAndMouse::{
    GetKeyState, TME_LEAVE, TRACKMOUSEEVENT, TrackMouseEvent, VK_CONTROL,
};
use windows_sys::Win32::UI::Shell::{
    NIF_ICON, NIF_MESSAGE, NIF_TIP, NIM_ADD, NIM_DELETE, NIM_SETVERSION, NIN_POPUPCLOSE,
    NIN_POPUPOPEN, NIN_SELECT, NOTIFYICON_VERSION_4, NOTIFYICONDATAW, NOTIFYICONIDENTIFIER,
    SHCNE_ASSOCCHANGED, SHCNF_IDLIST, SHChangeNotify, Shell_NotifyIconGetRect, Shell_NotifyIconW,
    ShellExecuteW,
};
use windows_sys::Win32::UI::WindowsAndMessaging::{
    AppendMenuW, CREATESTRUCTW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyMenu,
    DestroyWindow, DispatchMessageW, FindWindowW, GWLP_USERDATA, GetClientRect, GetCursorPos,
    GetMessageW, GetSystemMetrics, GetWindowLongPtrW, HMENU, HWND_TOPMOST, IDC_ARROW,
    IsWindowVisible, KillTimer, LoadCursorW, LoadIconW, MB_ICONERROR, MB_OK, MF_CHECKED,
    MF_SEPARATOR, MF_STRING, MF_UNCHECKED, MSG, MessageBoxW, NONCLIENTMETRICSW, PostMessageW,
    PostQuitMessage, RegisterClassW, SM_CXSCREEN, SM_CYSCREEN, SMTO_ABORTIFHUNG,
    SPI_GETNONCLIENTMETRICS, SW_HIDE, SW_SHOW, SW_SHOWNOACTIVATE, SW_SHOWNORMAL, SWP_NOACTIVATE,
    SWP_NOZORDER, SendMessageTimeoutW, SetForegroundWindow, SetTimer, SetWindowLongPtrW,
    SetWindowPos, ShowWindow, TPM_RETURNCMD, TPM_RIGHTBUTTON, TrackPopupMenu, TranslateMessage,
    WM_CLOSE, WM_CONTEXTMENU, WM_COPYDATA, WM_CREATE, WM_DESTROY, WM_DPICHANGED, WM_ENDSESSION,
    WM_ERASEBKGND, WM_KEYDOWN, WM_LBUTTONUP, WM_MOUSEMOVE, WM_PAINT, WM_QUERYENDSESSION,
    WM_RBUTTONUP, WM_SIZE, WM_TIMER, WNDCLASSW, WS_EX_NOACTIVATE, WS_EX_TOOLWINDOW, WS_EX_TOPMOST,
    WS_OVERLAPPEDWINDOW, WS_POPUP,
};

// The window class and message ids are shared with weaver.exe, which posts
// the restart message to this window.
use super::tray_ipc::{
    CLASS_NAME, OPEN_FILE_COPYDATA_ID, OPEN_FILES_MESSAGE, OPEN_WINDOW_MESSAGE,
    PAGE_SIGNAL_MESSAGE, RESTART_MESSAGE, SHUTDOWN_MESSAGE, TRAY_CALLBACK_MESSAGE,
    WEBVIEW_FAILED_MESSAGE,
};

use super::open_files::{
    self, MAX_PENDING_ITEMS, OPEN_ARGUMENT, OpenTarget, PageMessage, PendingOpens,
    open_message_json, parse_page_message,
};

use application_updater::windows_process::{
    StopPolicy, find_product_processes, stop_product_processes,
};

use super::shared::{
    self, DEFAULT_PORT, PopoverContent, PortGate, PortUse, QueueRow, SERVER_EXECUTABLE,
    SMOKE_SUCCESS_LINE, SMOKE_TIMEOUT, ServerSupervisor, WRAPPER_EXECUTABLE,
};
use super::windows_process;
use crate::windows_startup::{register_startup, startup_enabled, unregister_startup};
use weaver_server_disk::store::{Disk, Location};

const MUTEX_NAMESPACE: &str = "Global\\ScryerMedia.Weaver.Desktop.v1.Tray.";
const WEAVER_ICON_RESOURCE_ID: usize = 1;
// The notification icon's id within this window. There is only ever one, and
// every `NOTIFYICONDATAW` and `NOTIFYICONIDENTIFIER` has to name the same one.
const TRAY_ICON_ID: u32 = 1;
// The app window's own class. It is private to this process, and versioned
// like the tray class so a future layout change cannot be handed a window
// created by an older build.
const APP_WINDOW_CLASS: &str = "ScryerMedia.Weaver.Desktop.v1.AppWindow";
// The hover flyout's own class, versioned for the same reason.
const FLYOUT_WINDOW_CLASS: &str = "ScryerMedia.Weaver.Desktop.v1.Flyout";
// How long the server gets to stop when the session ends, or Restart Manager
// closes the tray. Shorter than a stop the user asks for: Windows bounds
// that stop itself, and ends the tray, with a "preventing sign-out" screen,
// if it waits longer.
const SESSION_END_STOP_TIMEOUT: Duration = Duration::from_secs(5);

// How far apart a stop by name looks for the processes it asked to exit, and
// how many looks fill `shared::GRACEFUL_STOP_TIMEOUT`: a server stopped by
// name gets the same time to exit as one the tray started.
const STOP_ASK_INTERVAL: Duration = Duration::from_millis(500);
const GRACEFUL_STOP_ASK_ATTEMPTS: u32 =
    (shared::GRACEFUL_STOP_TIMEOUT.as_millis() / STOP_ASK_INTERVAL.as_millis()) as u32;

// How long a terminated server the exiting tray adopted gets to disappear.
const EXIT_TERMINATE_WAIT: Duration = Duration::from_secs(1);

// `--shutdown` runs before the installer checks for files in use, and the
// upgrade helper runs it before the installer; both wait on it, so it finishes
// on its own clock whatever it finds: at most `SHUTDOWN_TRAY_EXIT_WAIT` for
// the running tray, then `SHUTDOWN_STOP_POLICY`'s budget for whatever is left.
//
// The running tray's own exit gives its server the full
// `shared::GRACEFUL_STOP_TIMEOUT` to stop, then gives an adopted one the
// same under `EXIT_STOP_POLICY`. This wait is both of those, the adopted
// server's terminate wait and seven seconds more, so the sweep below never
// ends a server the tray is still waiting on.
const SHUTDOWN_TRAY_EXIT_WAIT: Duration = shared::GRACEFUL_STOP_TIMEOUT
    .saturating_add(shared::GRACEFUL_STOP_TIMEOUT)
    .saturating_add(EXIT_TERMINATE_WAIT)
    .saturating_add(Duration::from_secs(7));
// Ask whatever is still running from the installation to exit, give it
// `shared::GRACEFUL_STOP_TIMEOUT`, then terminate it and give that two
// seconds.
const SHUTDOWN_STOP_POLICY: StopPolicy = StopPolicy {
    ask_attempts: GRACEFUL_STOP_ASK_ATTEMPTS,
    ask_interval: STOP_ASK_INTERVAL,
    terminate_wait: Duration::from_secs(2),
};

// How a tray that is exiting stops the server it adopted rather than started:
// the same wait as for one it started.
const EXIT_STOP_POLICY: StopPolicy = StopPolicy {
    ask_attempts: GRACEFUL_STOP_ASK_ATTEMPTS,
    ask_interval: STOP_ASK_INTERVAL,
    terminate_wait: EXIT_TERMINATE_WAIT,
};

// The same stop when the session ends: three seconds in all, for the reason
// `SESSION_END_STOP_TIMEOUT` is short.
const SESSION_END_EXIT_STOP_POLICY: StopPolicy = StopPolicy {
    ask_attempts: 4,
    ask_interval: STOP_ASK_INTERVAL,
    terminate_wait: EXIT_TERMINATE_WAIT,
};

// The argument Windows restarts the tray with after it closed it for an
// installer or a restart: the sign-in start, which brings the server back
// without opening a window over whatever the user is doing.
const RESTART_ARGUMENT: &str = "--login-start";

// The app window's default size, and the smallest window WebView2 is asked to
// lay the UI out in. These are logical (96-DPI) pixels; `create_app_window`
// scales them by the system DPI so the window never opens below this size on
// a high-density display.
const APP_WINDOW_WIDTH: i32 = 1280;
const APP_WINDOW_HEIGHT: i32 = 800;

// Caption colors for the app window's title bar, one pair per system
// appearance. They predate the web UI's current palette (apps/weaver-web/src/next/theme.css,
// whose ground is #1a1b1e in both appearances). COLORREF byte order is
// 0x00BBGGRR.
const CAPTION_DARK_BACKGROUND: u32 = 0x0014_0905; // #050914
const CAPTION_DARK_TEXT: u32 = 0x00FF_E5DB; // #dbe5ff
const CAPTION_LIGHT_BACKGROUND: u32 = 0x00FC_F9F8; // #f8f9fc
const CAPTION_LIGHT_TEXT: u32 = 0x002A_170F; // #0f172a

// The WebView2 profile lives under the desktop profile directory, never
// beside the executable: the wrapper is installed into Program Files, where
// WebView2's default user-data folder would be unwritable and environment
// creation would fail for every user.
const WEBVIEW_USER_DATA_DIR: &str = "WebView2";

// The hover flyout's geometry, in logical (96-DPI) pixels. Every value is the
// macOS popover's: the same 300-point width, its 14-point inset, the 10 points
// between its blocks and the 3 points inside a row. `flyout_metrics` scales
// them for the display.
const FLYOUT_WIDTH: i32 = shared::POPOVER_WIDTH as i32;
const FLYOUT_PADDING: i32 = 14;
const FLYOUT_BLOCK_GAP: i32 = 10;
const FLYOUT_ROW_GAP: i32 = 3;
// The progress bar's height, and how far the flyout sits from the icon.
const FLYOUT_BAR_HEIGHT: i32 = 6;
const FLYOUT_ICON_GAP: i32 = 8;

// Timer ids. The poll timer runs on the tray window and the close timer on the
// flyout, so they could share an id; they do not, because a single id space
// is what makes a stray `KillTimer` impossible to get wrong. The smoke
// watchdog's id 1 belongs to a window neither of these ever sees.
const FLYOUT_POLL_TIMER: usize = 100;
const FLYOUT_CLOSE_TIMER: usize = 101;

// How often the tray looks for a finished fetch while the flyout is up, and
// how often it asks the server again. Nothing is polled while the flyout is
// hidden, so an idle tray makes no requests at all.
const FLYOUT_POLL_INTERVAL_MS: u32 = 200;
const FLYOUT_REFRESH_INTERVAL: Duration = Duration::from_secs(2);
// How long the flyout survives the pointer leaving it. The gap between the
// icon and the flyout is crossed with the pointer inside neither, so closing
// immediately would make the flyout unreachable.
const FLYOUT_CLOSE_GRACE_MS: u32 = 250;

// What the flyout shows before the first fetch has answered — the same line
// the macOS popover shows in the same moment.
const FLYOUT_PLACEHOLDER: &str = "Checking Weaver…";

// `NIN_KEYSELECT`, which windows-sys does not name: the notification the shell
// sends when the icon is chosen from the keyboard rather than the mouse. It is
// `NIN_SELECT + 1` in `shellapi.h` and has been since the notification area
// gained keyboard access.
const NIN_KEYSELECT: u32 = NIN_SELECT + 1;

// The virtual key for Ctrl+W, which hides the app window. `VK_W` has no name
// in the Windows headers either: the letter keys are their ASCII codes.
const HIDE_WINDOW_VIRTUAL_KEY: u32 = b'W' as u32;

const MENU_OPEN: u32 = 1;
const MENU_START: u32 = 2;
const MENU_STOP: u32 = 3;
const MENU_RESTART: u32 = 4;
const MENU_OPEN_LOGS: u32 = 5;
const MENU_TOGGLE_STARTUP: u32 = 6;
const MENU_EXIT: u32 = 7;
const MENU_OPEN_BROWSER: u32 = 8;

#[derive(Debug)]
enum LaunchMode {
    Interactive,
    Login,
    Shutdown,
    RegisterStartup,
    UnregisterStartup,
    UninstallCleanup,
    WebviewSmoke,
    // `--open <target>`: a `.nzb` or `.torrent` file or a `magnet:` link the
    // shell asked Weaver to open.
    Open(OpenTarget),
    PrintVersion,
}

pub(super) fn run() -> Result<(), String> {
    let mode = launch_mode(std::env::args_os().skip(1))?;
    match &mode {
        LaunchMode::PrintVersion => {
            println!("{}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        LaunchMode::RegisterStartup => {
            let executable = std::env::current_exe()
                .map_err(|error| format!("failed to resolve weaver-tray.exe path: {error}"))?;
            return register_startup(&executable);
        }
        LaunchMode::UnregisterStartup => return unregister_startup(),
        LaunchMode::Shutdown => return shutdown_existing_instance(),
        LaunchMode::UninstallCleanup => {
            uninstall_cleanup();
            return Ok(());
        }
        LaunchMode::WebviewSmoke => return smoke::run(),
        LaunchMode::Interactive | LaunchMode::Login | LaunchMode::Open(_) => {}
    }

    let instance = InstanceGuard::acquire()?;
    if !instance.is_primary() {
        if let LaunchMode::Open(target) = &mode {
            return send_open_target_to_existing_instance(target);
        }
        // FindWindowW is session-local. A same-session invocation opens the existing
        // window; a second session for the same user simply leaves the owner alone.
        let _ = signal_existing_instance(OPEN_WINDOW_MESSAGE);
        return Ok(());
    }

    let profile_dir = shared::desktop_profile_dir()?;
    let supervisor = ServerSupervisor::new(profile_dir.clone(), DEFAULT_PORT);
    supervisor.ensure_profile_dirs()?;
    if shared::note_version_change(&profile_dir, env!("CARGO_PKG_VERSION")) {
        refresh_shell_icons();
    }

    // WebView2 is a COM API and this is the thread that will own it. The tray
    // works without it — the fallback is the user's browser — so a failure
    // here is reported and then ignored.
    initialize_com();

    let class_name = wide(CLASS_NAME);
    let window_class = WNDCLASSW {
        lpfnWndProc: Some(window_proc),
        lpszClassName: class_name.as_ptr(),
        ..Default::default()
    };
    // SAFETY: The class name and callback remain valid for process lifetime.
    if unsafe { RegisterClassW(&window_class) } == 0 {
        return Err(format!(
            "failed to register Weaver tray window class: {}",
            std::io::Error::last_os_error()
        ));
    }

    // SAFETY: The registered class name is valid and this creates an invisible top-level window.
    let window = unsafe {
        CreateWindowExW(
            0,
            class_name.as_ptr(),
            ptr::null(),
            0,
            0,
            0,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null(),
        )
    };
    if window.is_null() {
        return Err(format!(
            "failed to create Weaver tray window: {}",
            std::io::Error::last_os_error()
        ));
    }

    register_for_restart();

    let mut state = Box::new(TrayState::new(
        supervisor,
        matches!(mode, LaunchMode::Login),
    ));
    if let LaunchMode::Open(target) = mode {
        state.received_targets.push(target);
        // SAFETY: The window was created above on this thread.
        unsafe { PostMessageW(window, OPEN_FILES_MESSAGE, 0, 0) };
    }
    let state = Box::into_raw(state);
    // SAFETY: The Box allocation remains alive until after the message loop exits.
    unsafe { SetWindowLongPtrW(window, GWLP_USERDATA, state.cast::<c_void>() as _) };

    // SAFETY: State is initialized and uniquely owned by this UI thread.
    let startup_result = unsafe { (&mut *state).initialize(window) };
    if let Err(error) = startup_result {
        // SAFETY: The window is ours and the Box was allocated above.
        unsafe {
            DestroyWindow(window);
            drop(Box::from_raw(state));
        }
        return Err(error);
    }

    let mut message = MSG::default();
    loop {
        // SAFETY: `message` is valid writable storage for the duration of the call.
        let result = unsafe { GetMessageW(&mut message, ptr::null_mut(), 0, 0) };
        if result == -1 {
            // SAFETY: The Box was allocated above and is no longer accessed after this drop.
            unsafe { drop(Box::from_raw(state)) };
            return Err(format!(
                "failed to receive Weaver tray message: {}",
                std::io::Error::last_os_error()
            ));
        }
        if result == 0 {
            break;
        }
        // SAFETY: The message was populated by GetMessageW.
        unsafe {
            TranslateMessage(&message);
            DispatchMessageW(&message);
        }
    }

    // SAFETY: The state is no longer reachable once the window was destroyed.
    unsafe { drop(Box::from_raw(state)) };
    drop(instance);
    Ok(())
}

// Only the first argument chooses the mode; `--open` also takes the one
// argument after it.
fn launch_mode(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<LaunchMode, String> {
    match args.next() {
        None => Ok(LaunchMode::Interactive),
        Some(value) if value == "--login-start" => Ok(LaunchMode::Login),
        Some(value) if value == "--shutdown" => Ok(LaunchMode::Shutdown),
        Some(value) if value == "--register-startup" => Ok(LaunchMode::RegisterStartup),
        Some(value) if value == "--unregister-startup" => Ok(LaunchMode::UnregisterStartup),
        Some(value) if value == "--uninstall-cleanup" => Ok(LaunchMode::UninstallCleanup),
        Some(value) if value == "--webview-smoke" => Ok(LaunchMode::WebviewSmoke),
        Some(value) if value == OPEN_ARGUMENT => {
            open_files::parse_open_argument(args).map(LaunchMode::Open)
        }
        Some(value) if value == "--version" || value == "-V" => Ok(LaunchMode::PrintVersion),
        // A link may carry a tracker passkey, so one is never echoed.
        Some(value)
            if value
                .to_string_lossy()
                .to_ascii_lowercase()
                .starts_with("magnet:") =>
        {
            Err("unrecognized weaver-tray argument: a magnet link without --open".to_string())
        }
        Some(value) => Err(format!(
            "unrecognized weaver-tray argument: {}",
            value.to_string_lossy()
        )),
    }
}

// `--open` with a tray already running: hand the target to it and exit. The
// path is made absolute first, because the running tray has its own working
// directory.
fn send_open_target_to_existing_instance(target: &OpenTarget) -> Result<(), String> {
    let units: Vec<u16> = match target {
        OpenTarget::File(path) => std::path::absolute(path)
            .map_err(|error| format!("could not open {}: {error}", target.label()))?
            .as_os_str()
            .encode_wide()
            .collect(),
        OpenTarget::Magnet(link) => link.encode_utf16().collect(),
    };
    let payload = open_files::encode_open_target(&units)
        .ok_or_else(|| format!("could not open {}: the path is too long", target.label()))?;
    let class_name = wide(CLASS_NAME);
    for _ in 0..40 {
        // SAFETY: The class name is a valid nul-terminated UTF-16 string.
        let window = unsafe { FindWindowW(class_name.as_ptr(), ptr::null()) };
        if !window.is_null() {
            let data = COPYDATASTRUCT {
                dwData: OPEN_FILE_COPYDATA_ID,
                cbData: payload.len() as u32,
                lpData: payload.as_ptr() as *mut c_void,
            };
            let mut answer = 0usize;
            // SAFETY: The target is a same-user Weaver tray window found by its
            // private class; `data` and the payload it points at outlive the
            // call, which copies them into the receiving process.
            let sent = unsafe {
                SendMessageTimeoutW(
                    window,
                    WM_COPYDATA,
                    0,
                    &data as *const COPYDATASTRUCT as LPARAM,
                    SMTO_ABORTIFHUNG,
                    10_000,
                    &mut answer,
                )
            };
            if sent == 0 || answer == 0 {
                return Err(format!(
                    "the running Weaver did not take {}",
                    target.label()
                ));
            }
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
    Err("another Weaver tray instance is starting but did not create its window".to_string())
}

// Ask Windows to start the tray again when it closes it for an installer
// (Restart Manager) or for an update restart, as every well-behaved desktop
// app does. Crashes and hangs are left out: a tray that keeps failing must not
// be brought back in a loop. A refusal costs only that convenience.
fn register_for_restart() {
    let argument = wide(RESTART_ARGUMENT);
    // SAFETY: `argument` is a nul-terminated UTF-16 string that outlives the
    // call, which copies it.
    let result = unsafe {
        RegisterApplicationRestart(argument.as_ptr(), RESTART_NO_CRASH | RESTART_NO_HANG)
    };
    if result < 0 {
        eprintln!("Weaver: failed to register the tray for restart (HRESULT 0x{result:08X})");
    }
}

// Have the shell read its icons again.
//
// An upgrade replaces the executable in place, and the shell keys its icon
// cache on the path: the Start menu, the taskbar and the shortcut go on
// showing the icon the previous version carried until something says icons
// changed. Asked for once per upgrade, since every shell window redraws.
fn refresh_shell_icons() {
    // SAFETY: This event takes no items, so both item pointers are null.
    unsafe {
        SHChangeNotify(
            SHCNE_ASSOCCHANGED as i32,
            SHCNF_IDLIST,
            ptr::null(),
            ptr::null(),
        )
    };
}

// Put this thread into a single-threaded apartment for WebView2.
//
// The result is deliberately discarded: already-initialized is not a
// failure, and a genuinely broken COM apartment surfaces moments later as a
// WebView2 environment-creation error, which already falls back to the
// browser.
fn initialize_com() {
    // SAFETY: This is the tray's only thread and it stays in this apartment
    // for the process lifetime.
    unsafe {
        let _ = CoInitializeEx(None, COINIT_APARTMENTTHREADED);
    }
}

fn tray_mutex_name() -> Result<String, String> {
    let username = std::env::var("USERNAME")
        .map_err(|_| "USERNAME is not set; cannot scope the Weaver tray instance".to_string())?;
    let domain = std::env::var("USERDOMAIN").unwrap_or_default();
    Ok(tray_mutex_name_for_user(&domain, &username))
}

fn tray_mutex_name_for_user(domain: &str, username: &str) -> String {
    let identity = if domain.is_empty() {
        username.to_string()
    } else {
        format!("{domain}\\{username}")
    };
    let encoded = identity
        .encode_utf16()
        .map(|unit| format!("{unit:04X}"))
        .collect::<String>();
    format!("{MUTEX_NAMESPACE}{encoded}")
}

struct InstanceGuard(HANDLE, bool);

impl InstanceGuard {
    fn acquire() -> Result<Self, String> {
        let name = wide(&tray_mutex_name()?);
        // SAFETY: `name` is nul-terminated and remains live for this call.
        let handle = unsafe { CreateMutexW(ptr::null(), 0, name.as_ptr()) };
        if handle.is_null() {
            return Err(format!(
                "failed to create Weaver tray instance mutex: {}",
                std::io::Error::last_os_error()
            ));
        }
        // SAFETY: GetLastError reads the result associated with CreateMutexW above.
        let is_primary = unsafe { GetLastError() } != ERROR_ALREADY_EXISTS;
        Ok(Self(handle, is_primary))
    }

    fn is_primary(&self) -> bool {
        self.1
    }
}

impl Drop for InstanceGuard {
    fn drop(&mut self) {
        // SAFETY: This guard owns the mutex handle returned by CreateMutexW.
        unsafe { CloseHandle(self.0) };
    }
}

fn signal_existing_instance(message: u32) -> Result<(), String> {
    let class_name = wide(CLASS_NAME);
    for _ in 0..40 {
        // SAFETY: The class name is a valid nul-terminated UTF-16 string.
        let window = unsafe { FindWindowW(class_name.as_ptr(), ptr::null()) };
        if !window.is_null() {
            // SAFETY: The target is a same-user Weaver tray window identified by its private class.
            if unsafe { PostMessageW(window, message, 0, 0) } == 0 {
                return Err(format!(
                    "failed to signal existing Weaver tray instance: {}",
                    std::io::Error::last_os_error()
                ));
            }
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
    Err("another Weaver tray instance is starting but did not create its window".to_string())
}

// `--shutdown`: stop every Weaver process running from this installation.
//
// The installer runs this before it checks for files in use, and the upgrade
// helper runs it before the installer, so the job is to leave nothing behind
// that holds the installed binaries — not merely to close this user's tray. A
// server the tray adopted instead of starting, one orphaned by a tray that
// was ended from Task Manager, another user's tray: each would otherwise keep
// a file open, and msiexec would answer with a files-in-use prompt that a
// passive install never shows.
//
// The running tray is asked first, because it stops its own server
// gracefully. Whatever is still running from the install directory after
// that — this process aside — is asked to exit, then terminated once
// `SHUTDOWN_STOP_POLICY` runs out. A process this command may not open, such
// as another user's seen from an unelevated run, is not found at all; the
// installer runs this elevated, where nothing is out of reach. It succeeds
// when nothing it found is left running.
fn shutdown_existing_instance() -> Result<(), String> {
    let started = Instant::now();
    // Held until the sweep is done, so a tray launched meanwhile finds an
    // owner and does not start a server under the stop.
    let instance = InstanceGuard::acquire()?;
    if !instance.is_primary() {
        match signal_existing_instance(SHUTDOWN_MESSAGE) {
            Ok(()) => wait_for_tray_window_to_close(started + SHUTDOWN_TRAY_EXIT_WAIT),
            // A tray that holds the mutex but has no window is stuck; the
            // sweep below ends it.
            Err(error) => eprintln!("Weaver: {error}"),
        }
    }

    let install_dir = installation_dir()?;
    let report = stop_product_processes(
        &[SERVER_EXECUTABLE, WRAPPER_EXECUTABLE],
        &install_dir,
        &[],
        SHUTDOWN_STOP_POLICY,
    );
    drop(instance);

    if report.all_stopped() {
        Ok(())
    } else {
        Err(format!(
            "Weaver processes {:?} in {} are still running after being asked to stop and terminated",
            report.remaining,
            install_dir.display()
        ))
    }
}

// The directory this tray, and the server beside it, are installed in.
fn installation_dir() -> Result<PathBuf, String> {
    std::env::current_exe()
        .map_err(|error| format!("failed to resolve weaver-tray.exe path: {error}"))?
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| "weaver-tray.exe has no parent directory".to_string())
}

// Wait for this session's tray window to go away, or for `deadline`.
fn wait_for_tray_window_to_close(deadline: Instant) {
    let class_name = wide(CLASS_NAME);
    while Instant::now() < deadline {
        // SAFETY: The class name is a valid nul-terminated UTF-16 string.
        if unsafe { FindWindowW(class_name.as_ptr(), ptr::null()) }.is_null() {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
}

// How often, and how far apart, an uninstall tries to remove the profile.
// WebView2's browser processes outlive the tray by a moment and hold its
// data open until they exit.
const PROFILE_REMOVAL_ATTEMPTS: u32 = 20;
const PROFILE_REMOVAL_RETRY_DELAY: Duration = Duration::from_millis(500);

// Remove what Weaver keeps for this Windows user: the profile's database,
// logs and WebView2 data, and the Credential Manager key. The MSI runs this
// on uninstall once the tray has stopped. The uninstall may be silent, so
// nothing here may raise a dialog, and a leftover file must not fail it.
fn uninstall_cleanup() {
    let profile_dir = match shared::desktop_profile_dir() {
        Ok(profile_dir) => profile_dir,
        Err(error) => {
            eprintln!("Weaver: {error}");
            return;
        }
    };
    for attempt in 1..=PROFILE_REMOVAL_ATTEMPTS {
        let problems = shared::remove_desktop_profile(&profile_dir);
        if problems.is_empty() {
            break;
        }
        if attempt == PROFILE_REMOVAL_ATTEMPTS {
            for problem in problems {
                eprintln!("Weaver: {problem}");
            }
            break;
        }
        thread::sleep(PROFILE_REMOVAL_RETRY_DELAY);
    }
    // The key goes only once the database it encrypts is gone. A database
    // that could not be removed would otherwise be unreadable after a
    // reinstall, and the server refuses to start rather than replace a lost
    // key.
    if Disk::local()
        .exists_blocking(&Location::local(profile_dir.join("weaver.db")))
        .unwrap_or(false)
    {
        eprintln!("Weaver: the database is still present, keeping its Credential Manager key");
        return;
    }
    if let Err(error) =
        weaver_server_core::persistence::encryption::delete_windows_credential_key(&profile_dir)
    {
        eprintln!("Weaver: {error}");
    }
}

struct TrayState {
    supervisor: ServerSupervisor,
    // The session is ending: the stop at teardown keeps the short limit.
    session_ending: bool,
    login_start: bool,
    icon_added: bool,
    // The app window, once it has been created. It is created hidden and
    // shown by the WebView2 controller callback, so the window exists for a
    // moment before there is anything in it — reopening during that moment
    // shows an empty frame, which is what every WebView2 host does and is
    // still better than the alternative of ignoring the user's click.
    app_window: Option<HWND>,
    // What the app window shows came from something that no longer holds the
    // port, so the next open loads it again.
    app_page_stale: bool,
    // Set while the user is being asked about a foreign listener.
    asking: bool,
    // Set once the app window class has been registered with the system,
    // which may only happen once per process.
    app_class_registered: bool,
    // The hover flyout, created on first hover and then hidden and reused.
    // Destroying it per hover would throw away its fonts and its window every
    // time the pointer crossed the icon.
    flyout: Option<HWND>,
    flyout_class_registered: bool,
    // Where the last hover happened, so a flyout that grows or shrinks with a
    // new snapshot stays anchored to the icon it was opened from.
    flyout_anchor: POINT,
    // Whether the poll timer is running. `SetTimer` on a live id restarts it
    // rather than failing, so this is what keeps a second hover from resetting
    // the refresh clock.
    queue_polling: bool,
    // Where a finished fetch leaves its result for the message loop to draw.
    queue_result: Arc<Mutex<Option<PopoverContent>>>,
    // The browser session the wrapper reuses across fetches. Only the fetch
    // thread touches it, and only one fetch runs at a time.
    queue_cookie: Arc<Mutex<Option<String>>>,
    queue_fetching: Arc<AtomicBool>,
    queue_fetched_at: Option<Instant>,
    // Set once a fetch has answered, so a reopened flyout shows the last queue
    // rather than the placeholder again.
    queue_answered: bool,
    // Whether the shell accepted `NOTIFYICON_VERSION_4` for the icon, which
    // decides which member of each click's message pair `tray_callback`
    // answers.
    version4: bool,
    // Whether `TrackPopupMenu`'s modal loop is running. That loop dispatches
    // queued messages, so a second menu request arriving during it must be
    // dropped rather than opening a menu under the menu.
    menu_open: bool,
    // Targets from `--open` or a second instance, not yet read.
    received_targets: Vec<OpenTarget>,
    // Read files and links waiting for the page.
    pending_opens: PendingOpens,
    // Set while the loaded page has said it can take files and links, and
    // cleared by every navigation.
    page_ready: bool,
}

impl TrayState {
    fn new(supervisor: ServerSupervisor, login_start: bool) -> Self {
        Self {
            supervisor,
            session_ending: false,
            login_start,
            icon_added: false,
            app_window: None,
            app_page_stale: false,
            asking: false,
            app_class_registered: false,
            flyout: None,
            flyout_class_registered: false,
            flyout_anchor: POINT { x: 0, y: 0 },
            queue_polling: false,
            queue_result: Arc::new(Mutex::new(None)),
            queue_cookie: Arc::new(Mutex::new(None)),
            queue_fetching: Arc::new(AtomicBool::new(false)),
            queue_fetched_at: None,
            queue_answered: false,
            version4: false,
            menu_open: false,
            received_targets: Vec::new(),
            pending_opens: PendingOpens::default(),
            page_ready: false,
        }
    }

    unsafe fn initialize(&mut self, window: HWND) -> Result<(), String> {
        // SAFETY: The window is live for the duration of tray initialization.
        unsafe { self.add_icon(window)? };
        let started = if self.login_start {
            match self.supervisor.start() {
                Ok(PortUse::Allowed) => Ok(()),
                Ok(PortUse::AskFirst) => self.open_weaver(window),
                Err(error) => Err(error),
            }
        } else {
            if let Err(error) = self.enable_startup() {
                show_error("Weaver", &error);
            }
            self.open_weaver(window)
        };
        // A server that cannot start leaves the tray up: its menu is how the
        // user tries again and finds the log, and a tray that vanished would
        // leave them neither.
        if let Err(error) = started {
            show_error(
                "Weaver",
                &format!(
                    "{error}\n\nWeaver is still in the notification area: choose Open Weaver to try again, or Open Logs."
                ),
            );
        }
        Ok(())
    }

    unsafe fn add_icon(&mut self, window: HWND) -> Result<(), String> {
        // SAFETY: Resource ID 1 is the application-owned multi-resolution Weaver icon.
        let icon = unsafe {
            LoadIconW(
                GetModuleHandleW(ptr::null()),
                WEAVER_ICON_RESOURCE_ID as *const u16,
            )
        };
        if icon.is_null() {
            return Err(format!(
                "failed to load Weaver tray icon: {}",
                std::io::Error::last_os_error()
            ));
        }
        let mut data = NOTIFYICONDATAW {
            cbSize: std::mem::size_of::<NOTIFYICONDATAW>() as u32,
            hWnd: window,
            uID: TRAY_ICON_ID,
            uFlags: NIF_MESSAGE | NIF_ICON | NIF_TIP,
            uCallbackMessage: TRAY_CALLBACK_MESSAGE,
            hIcon: icon,
            ..Default::default()
        };
        // `szTip` still names the icon in the overflow flyout and to a screen
        // reader. `NIF_SHOWTIP` is deliberately absent: under
        // `NOTIFYICON_VERSION_4` it restores the plain textual tooltip, and the
        // whole point of the version is that the shell suppresses that tooltip
        // and sends `NIN_POPUPOPEN` so the application can draw a richer one.
        // Filled through a copy: 32-bit Windows packs this struct, so a
        // reference to the field could be unaligned.
        let mut tip = data.szTip;
        write_wide_buffer(&mut tip, "Weaver");
        data.szTip = tip;
        // SAFETY: `data` is initialized and remains live through the system call.
        if unsafe { Shell_NotifyIconW(NIM_ADD, &data) } == 0 {
            return Err(format!(
                "failed to add Weaver tray icon: {}",
                std::io::Error::last_os_error()
            ));
        }
        self.icon_added = true;

        // Version 4 is what delivers hover notifications, and it re-encodes the
        // callback: the event moves into the low word of `lparam` and the
        // anchor point into `wparam`. `window_proc` decodes both. A shell that
        // refuses the version leaves the icon on the legacy encoding, which
        // that decode still understands, so this is not fatal — but
        // `tray_callback` has to know which encoding is live, because a
        // version-4 shell sends a click as both its own notification and the
        // legacy mouse message.
        data.Anonymous.uVersion = NOTIFYICON_VERSION_4;
        // SAFETY: As above; `NIM_SETVERSION` reads `cbSize`, the window, the id
        // and the version union, all of which are set.
        self.version4 = unsafe { Shell_NotifyIconW(NIM_SETVERSION, &data) } != 0;
        Ok(())
    }

    unsafe fn remove_icon(&mut self, window: HWND) {
        if !self.icon_added {
            return;
        }
        let data = NOTIFYICONDATAW {
            cbSize: std::mem::size_of::<NOTIFYICONDATAW>() as u32,
            hWnd: window,
            uID: TRAY_ICON_ID,
            ..Default::default()
        };
        // SAFETY: The notification data identifies the icon added by this process.
        unsafe { Shell_NotifyIconW(NIM_DELETE, &data) };
        self.icon_added = false;
    }

    // Show the Weaver UI in the app window, starting the server first.
    fn open_weaver(&mut self, tray_window: HWND) -> Result<(), String> {
        // The window the user just asked for would come up over the flyout the
        // same pointer opened, so the flyout goes first — and without its
        // grace period, because the pointer is not coming back.
        self.hide_flyout(tray_window);
        if !self.wait_for_ready_server(tray_window)? {
            return Ok(());
        }

        if let Some(window) = self.app_window {
            if std::mem::take(&mut self.app_page_stale)
                && let Some(webview) = app_webview(window)
            {
                self.page_ready = false;
                let url = windows::core::HSTRING::from(shared::app_url(self.supervisor.port()));
                // SAFETY: The webview belongs to the app window on this thread.
                unsafe { webview.Navigate(&url) }
                    .map_err(|error| format!("WebView2 could not open Weaver: {error}"))?;
            }
            show_and_focus(window);
            return Ok(());
        }

        match self.create_app_window(tray_window) {
            Ok(()) => Ok(()),
            Err(error) => {
                // A machine without the WebView2 runtime is a supported
                // machine: it gets the browser, exactly as every build before
                // this one did.
                eprintln!("Weaver: {error}; opening the browser instead");
                self.open_in_browser(tray_window)
            }
        }
    }

    // Open the Weaver UI in the user's default browser. This is also the
    // fallback whenever the embedded browser cannot be started.
    fn open_in_browser(&mut self, tray_window: HWND) -> Result<(), String> {
        if !self.wait_for_ready_server(tray_window)? {
            return Ok(());
        }
        open_target(&shared::app_url(self.supervisor.port()))
    }

    // False when the user would not open what holds the port.
    fn wait_for_ready_server(&mut self, tray_window: HWND) -> Result<bool, String> {
        let started = self.supervisor.start()?;
        if !self.may_use_port(tray_window, started) {
            return Ok(false);
        }
        let waited = self.supervisor.wait_until_ready()?;
        if !self.may_use_port(tray_window, waited) {
            return Ok(false);
        }
        if let Some(code) = self.supervisor.take_setup_code() {
            show_setup_code(&code);
        }
        Ok(true)
    }

    // Whether the port may be used, asking the user about a foreign listener.
    // Anything but opening it quits.
    fn may_use_port(&mut self, tray_window: HWND, port_use: PortUse) -> bool {
        match port_use {
            PortUse::Allowed => return true,
            PortUse::AskFirst => {}
        }
        // The dialog pumps messages, which can ask for the window again.
        if std::mem::replace(&mut self.asking, true) {
            return false;
        }
        let open = confirm_foreign_listener(self.supervisor.port());
        self.asking = false;
        if open {
            self.supervisor.gate().open_foreign();
            // Whatever the window shows was loaded from something else.
            self.app_page_stale = true;
        } else {
            // SAFETY: The tray window is owned by this thread. Posted, so the
            // tray is torn down from the message loop and not from in here.
            unsafe { PostMessageW(tray_window, SHUTDOWN_MESSAGE, 0, 0) };
        }
        open
    }

    // A start or restart that found a foreign listener asks about it by
    // opening the window.
    fn open_if_foreign(&mut self, tray_window: HWND, port_use: PortUse) -> Result<(), String> {
        match port_use {
            PortUse::Allowed => Ok(()),
            PortUse::AskFirst => self.open_weaver(tray_window),
        }
    }

    // Load the app again through the one path that asks about a foreign
    // listener first. Posted: it is asked for from inside WebView2 callbacks.
    fn reopen(&mut self, tray_window: HWND) {
        self.page_ready = false;
        self.app_page_stale = true;
        // SAFETY: The tray window is owned by this thread.
        unsafe { PostMessageW(tray_window, OPEN_WINDOW_MESSAGE, 0, 0) };
    }

    // Create the app window and start WebView2 in it.
    //
    // Everything after the window itself is asynchronous: WebView2 delivers
    // its environment and controller through the message loop, so the tray
    // state is never borrowed across a nested message pump.
    fn create_app_window(&mut self, tray_window: HWND) -> Result<(), String> {
        self.register_app_window_class()?;
        let user_data_folder = self.supervisor.profile_dir().join(WEBVIEW_USER_DATA_DIR);
        Disk::local()
            .create_dir_all_blocking(&Location::local(user_data_folder.as_path()))
            .map_err(|error| {
                format!(
                    "failed to create the WebView2 profile at {}: {error}",
                    user_data_folder.display()
                )
            })?;

        let window = create_app_window(APP_WINDOW_WIDTH, APP_WINDOW_HEIGHT, "Weaver")?;
        let url = shared::app_url(self.supervisor.port());
        let origin = shared::app_origin(self.supervisor.port());
        let gate = self.supervisor.gate();
        if let Err(error) = start_webview(tray_window, window, &user_data_folder, url, origin, gate)
        {
            // SAFETY: The window was created above and has not been handed out.
            unsafe { DestroyWindow(window) };
            return Err(error);
        }
        self.app_window = Some(window);
        self.app_page_stale = false;
        Ok(())
    }

    fn register_app_window_class(&mut self) -> Result<(), String> {
        if self.app_class_registered {
            return Ok(());
        }
        let class_name = wide(APP_WINDOW_CLASS);
        // SAFETY: Resource ID 1 is the application-owned multi-resolution Weaver icon,
        // and IDC_ARROW is a system cursor that is always present.
        let (icon, cursor, instance) = unsafe {
            let instance = GetModuleHandleW(ptr::null());
            (
                LoadIconW(instance, WEAVER_ICON_RESOURCE_ID as *const u16),
                LoadCursorW(ptr::null_mut(), IDC_ARROW),
                instance,
            )
        };
        let window_class = WNDCLASSW {
            lpfnWndProc: Some(app_window_proc),
            lpszClassName: class_name.as_ptr(),
            hInstance: instance,
            hIcon: icon,
            hCursor: cursor,
            ..Default::default()
        };
        // SAFETY: The class name and callback remain valid for process lifetime.
        if unsafe { RegisterClassW(&window_class) } == 0 {
            return Err(format!(
                "failed to register the Weaver app window class: {}",
                std::io::Error::last_os_error()
            ));
        }
        self.app_class_registered = true;
        Ok(())
    }

    // A second instance's target, checked before it is queued: the data id,
    // the length, the kind, and for a file that it exists. Returns whether it
    // was taken.
    fn receive_open_target(&mut self, tray_window: HWND, data: &COPYDATASTRUCT) -> bool {
        if data.lpData.is_null() || data.cbData == 0 {
            return false;
        }
        // SAFETY: For WM_COPYDATA the system maps `cbData` bytes at `lpData`
        // into this process for the duration of the message.
        let payload =
            unsafe { std::slice::from_raw_parts(data.lpData as *const u8, data.cbData as usize) };
        let Some(units) =
            open_files::decode_open_target(data.dwData, OPEN_FILE_COPYDATA_ID, payload)
        else {
            return false;
        };
        let target = <std::ffi::OsString as std::os::windows::ffi::OsStringExt>::from_wide(&units);
        let Some(target) = open_files::classify_open_target(target) else {
            return false;
        };
        if let OpenTarget::File(path) = &target
            && !shared::is_plain_file(path)
        {
            return false;
        }
        if self.received_targets.len() >= MAX_PENDING_ITEMS {
            return false;
        }
        self.received_targets.push(target);
        // SAFETY: The tray window is owned by this thread.
        unsafe { PostMessageW(tray_window, OPEN_FILES_MESSAGE, 0, 0) };
        true
    }

    // Reads the received targets, shows the window and hands what was read to
    // the page once it is listening.
    fn open_received_targets(&mut self, tray_window: HWND) -> Result<(), String> {
        let mut refusals = Vec::new();
        for target in std::mem::take(&mut self.received_targets) {
            let queued =
                open_files::open_target(&target).and_then(|item| self.pending_opens.push(item));
            if let Err(refusal) = queued {
                refusals.push(open_files::refusal_message(&target.label(), &refusal));
            }
        }
        if !refusals.is_empty() {
            show_error("Weaver", &refusals.join("\n"));
        }
        if self.pending_opens.is_empty() {
            return Ok(());
        }
        self.open_weaver(tray_window)?;
        if self.app_window.is_none() {
            self.abandon_pending_opens();
            return Ok(());
        }
        self.deliver_pending_opens(tray_window);
        Ok(())
    }

    // Posts every waiting item to the page once it has said it is listening.
    fn deliver_pending_opens(&mut self, tray_window: HWND) {
        if !self.page_ready || self.pending_opens.is_empty() {
            return;
        }
        // The page would send them on to whatever holds the port now.
        if self.supervisor.gate().refuses() {
            self.reopen(tray_window);
            return;
        }
        let Some(webview) = self.app_window.and_then(app_webview) else {
            return;
        };
        for item in self.pending_opens.take_all() {
            let message = windows::core::HSTRING::from(open_message_json(&item));
            // SAFETY: The webview belongs to the app window on this thread.
            if unsafe { webview.PostWebMessageAsString(&message) }.is_err() {
                self.page_ready = false;
                if let Err(refusal) = self.pending_opens.push(item) {
                    show_error("Weaver", &refusal.to_string());
                }
            }
        }
    }

    // Items that can no longer reach a page: the window could not be made,
    // so the user is told which ones were not opened.
    fn abandon_pending_opens(&mut self) {
        let labels: Vec<String> = self
            .pending_opens
            .take_all()
            .iter()
            .map(|item| item.label())
            .collect();
        if !labels.is_empty() {
            show_error(
                "Weaver",
                &format!(
                    "Weaver could not open its window, so these were not added: {}. Add them from the Weaver page in your browser.",
                    labels.join(", ")
                ),
            );
        }
    }

    fn page_signal(&mut self, tray_window: HWND, signal: PageSignal) {
        match signal {
            PageSignal::Ready => {
                self.page_ready = true;
                self.deliver_pending_opens(tray_window);
            }
            PageSignal::MakeDefault => {
                if let Err(error) = open_target(DEFAULT_APPS_SETTINGS) {
                    show_error("Weaver", &error);
                }
            }
            PageSignal::NotReady => self.page_ready = false,
            PageSignal::Refused => self.reopen(tray_window),
        }
    }

    // WebView2 could not be started after the window already existed. Tear
    // the window down and fall back to the browser.
    fn webview_failed(&mut self, tray_window: HWND) {
        if let Some(window) = self.app_window.take() {
            // SAFETY: The window belongs to this process and nothing else
            // holds it once it is taken out of the state.
            unsafe { DestroyWindow(window) };
        }
        self.page_ready = false;
        self.abandon_pending_opens();
        if let Err(error) = self.open_in_browser(tray_window) {
            show_error("Weaver", &error);
        }
    }

    // Restart a server that asked to be restarted from its own UI.
    //
    // Unlike the menu path, the server is already tearing itself down, so
    // the old process must be gone before the replacement starts:
    // `ServerSupervisor::start` returns early while the old one still runs,
    // so starting without waiting would silently leave the user with no
    // server at all.
    fn restart_requested_by_server(&mut self, tray_window: HWND) -> Result<(), String> {
        self.supervisor.wait_for_exit(shared::GRACEFUL_STOP_TIMEOUT);
        let restarted = match self.supervisor.start()? {
            PortUse::Allowed => self.supervisor.wait_until_ready()?,
            PortUse::AskFirst => PortUse::AskFirst,
        };
        self.open_if_foreign(tray_window, restarted)
    }

    // -- the hover flyout ----------------------------------------------------

    // Show the flyout beside the icon the pointer is on.
    //
    // A flyout that cannot be created is reported to the log and then
    // forgotten: a hover is not a request, and a modal dialog every time the
    // pointer crossed the notification area would be worse than no flyout.
    fn show_flyout(&mut self, tray_window: HWND, anchor: POINT) {
        let flyout = match self.ensure_flyout() {
            Ok(flyout) => flyout,
            Err(error) => {
                eprintln!("Weaver: {error}");
                return;
            }
        };
        // SAFETY: The flyout belongs to this thread; killing a timer that is
        // not set is a no-op.
        unsafe { KillTimer(flyout, FLYOUT_CLOSE_TIMER) };
        self.flyout_anchor = anchor;
        if !self.queue_answered {
            set_flyout_content(
                flyout,
                PopoverContent {
                    status: None,
                    rows: Vec::new(),
                    message: Some(FLYOUT_PLACEHOLDER.to_string()),
                },
            );
        }
        self.place_flyout(tray_window, flyout);
        // SAFETY: The flyout is a live window owned by this thread, and
        // `SW_SHOWNOACTIVATE` is what keeps the focused window focused.
        unsafe { ShowWindow(flyout, SW_SHOWNOACTIVATE) };
        self.begin_queue_polling(tray_window);
    }

    // The pointer left the icon. It may be on its way into the flyout, which
    // cancels this by killing the timer from its own message procedure.
    fn schedule_flyout_close(&self) {
        if let Some(flyout) = self.flyout {
            // SAFETY: The flyout is a live window owned by this thread.
            unsafe { SetTimer(flyout, FLYOUT_CLOSE_TIMER, FLYOUT_CLOSE_GRACE_MS, None) };
        }
    }

    // Close the flyout now, and stop asking the server anything.
    fn hide_flyout(&mut self, tray_window: HWND) {
        if let Some(flyout) = self.flyout {
            // SAFETY: The flyout is a live window owned by this thread.
            unsafe {
                KillTimer(flyout, FLYOUT_CLOSE_TIMER);
                ShowWindow(flyout, SW_HIDE);
            }
        }
        self.stop_queue_polling(tray_window);
    }

    fn ensure_flyout(&mut self) -> Result<HWND, String> {
        if let Some(flyout) = self.flyout {
            return Ok(flyout);
        }
        self.register_flyout_class()?;
        let flyout = create_flyout_window()?;
        self.flyout = Some(flyout);
        Ok(flyout)
    }

    fn register_flyout_class(&mut self) -> Result<(), String> {
        if self.flyout_class_registered {
            return Ok(());
        }
        let class_name = wide(FLYOUT_WINDOW_CLASS);
        // SAFETY: IDC_ARROW is a system cursor that is always present.
        let (cursor, instance) = unsafe {
            (
                LoadCursorW(ptr::null_mut(), IDC_ARROW),
                GetModuleHandleW(ptr::null()),
            )
        };
        let window_class = WNDCLASSW {
            lpfnWndProc: Some(flyout_window_proc),
            lpszClassName: class_name.as_ptr(),
            hInstance: instance,
            hCursor: cursor,
            ..Default::default()
        };
        // SAFETY: The class name and callback remain valid for process lifetime.
        if unsafe { RegisterClassW(&window_class) } == 0 {
            return Err(format!(
                "failed to register the Weaver flyout window class: {}",
                std::io::Error::last_os_error()
            ));
        }
        self.flyout_class_registered = true;
        Ok(())
    }

    // Size the flyout to whatever it is currently showing and put it beside
    // the icon. A snapshot with fewer rows than the last one shrinks the
    // window rather than leaving empty space under the queue.
    fn place_flyout(&self, tray_window: HWND, flyout: HWND) {
        let Some((width, height)) = flyout_size(flyout) else {
            return;
        };
        position_flyout(
            flyout,
            self.flyout_anchor,
            tray_icon_rect(tray_window),
            width,
            height,
        );
    }

    fn begin_queue_polling(&mut self, tray_window: HWND) {
        if self.queue_polling {
            return;
        }
        // The next tick starts a fetch immediately; a hover must not wait out a
        // refresh interval for its first answer.
        self.queue_fetched_at = None;
        // SAFETY: The tray window is live and the timer id is private to it.
        unsafe {
            SetTimer(
                tray_window,
                FLYOUT_POLL_TIMER,
                FLYOUT_POLL_INTERVAL_MS,
                None,
            )
        };
        self.queue_polling = true;
    }

    fn stop_queue_polling(&mut self, tray_window: HWND) {
        if !self.queue_polling {
            return;
        }
        // SAFETY: As above.
        unsafe { KillTimer(tray_window, FLYOUT_POLL_TIMER) };
        self.queue_polling = false;
    }

    // Timer tick: draw whatever the fetch thread has left, and start the next
    // fetch once the current answer is stale.
    //
    // The flyout closes itself after its own grace period, so this is also
    // where the tray notices that it has, and stops polling.
    fn poll_queue(&mut self, tray_window: HWND) {
        let Some(flyout) = self.flyout else {
            self.stop_queue_polling(tray_window);
            return;
        };
        // SAFETY: The flyout is a live window owned by this thread.
        if unsafe { IsWindowVisible(flyout) } == 0 {
            self.stop_queue_polling(tray_window);
            return;
        }

        let finished = self
            .queue_result
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(content) = finished {
            self.queue_answered = true;
            set_flyout_content(flyout, content);
            self.place_flyout(tray_window, flyout);
            // SAFETY: The flyout is live, and a null rectangle invalidates all
            // of it.
            unsafe { InvalidateRect(flyout, ptr::null(), 0) };
        }

        let due = self
            .queue_fetched_at
            .is_none_or(|started| started.elapsed() >= FLYOUT_REFRESH_INTERVAL);
        if due && !self.queue_fetching.load(Ordering::Acquire) {
            self.spawn_queue_fetch();
        }
    }

    // Fetch off the message loop's thread. A tray that stalls while a socket
    // times out is worse than a flyout that fills in a moment late.
    fn spawn_queue_fetch(&mut self) {
        let gate = self.supervisor.gate();
        let result = Arc::clone(&self.queue_result);
        let cookie = Arc::clone(&self.queue_cookie);
        let fetching = Arc::clone(&self.queue_fetching);

        fetching.store(true, Ordering::Release);
        self.queue_fetched_at = Some(Instant::now());
        thread::spawn(move || {
            let content = {
                let mut cookie = cookie
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                shared::fetch_popover_content(&gate, &mut cookie)
            };
            *result
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(content);
            // Released after the result is visible, so the timer never starts a
            // second fetch over an answer it has not drawn yet.
            fetching.store(false, Ordering::Release);
        });
    }

    fn show_menu(&mut self, window: HWND) -> Result<(), String> {
        if self.menu_open {
            return Ok(());
        }
        self.menu_open = true;
        let result = self.show_menu_inner(window);
        self.menu_open = false;
        result
    }

    fn show_menu_inner(&mut self, window: HWND) -> Result<(), String> {
        // The menu comes up where the flyout already is, so the flyout goes.
        self.hide_flyout(window);
        // SAFETY: CreatePopupMenu creates a menu owned by this function until DestroyMenu.
        let menu = unsafe { CreatePopupMenu() };
        if menu.is_null() {
            return Err(format!(
                "failed to create Weaver tray menu: {}",
                std::io::Error::last_os_error()
            ));
        }

        let result = (|| {
            append_menu(menu, MENU_OPEN, "Open Weaver", MF_STRING)?;
            append_menu(menu, MENU_OPEN_BROWSER, "Open in Browser", MF_STRING)?;
            append_menu(menu, MENU_START, "Start Weaver", MF_STRING)?;
            append_menu(menu, MENU_STOP, "Stop Weaver", MF_STRING)?;
            append_menu(menu, MENU_RESTART, "Restart Weaver", MF_STRING)?;
            // SAFETY: A separator does not use its string argument.
            unsafe { AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null()) };
            append_menu(menu, MENU_OPEN_LOGS, "Open Logs", MF_STRING)?;
            let startup_flags = if startup_enabled()? {
                MF_STRING | MF_CHECKED
            } else {
                MF_STRING | MF_UNCHECKED
            };
            append_menu(menu, MENU_TOGGLE_STARTUP, "Start at sign-in", startup_flags)?;
            // SAFETY: A separator does not use its string argument.
            unsafe { AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null()) };
            append_menu(menu, MENU_EXIT, "Exit", MF_STRING)?;

            let mut point = POINT::default();
            // SAFETY: `point` is writable storage for the system call.
            if unsafe { GetCursorPos(&mut point) } == 0 {
                return Err(format!(
                    "failed to get cursor position for Weaver tray menu: {}",
                    std::io::Error::last_os_error()
                ));
            }
            // SAFETY: The tray window is owned by this process and the menu remains live.
            unsafe { SetForegroundWindow(window) };
            // SAFETY: The menu and owner window remain valid through the call.
            let command = unsafe {
                TrackPopupMenu(
                    menu,
                    TPM_RETURNCMD | TPM_RIGHTBUTTON,
                    point.x,
                    point.y,
                    0,
                    window,
                    ptr::null(),
                )
            };
            self.handle_menu_command(window, command as u32)
        })();

        // SAFETY: This function owns the menu created above.
        unsafe { DestroyMenu(menu) };
        result
    }

    fn handle_menu_command(&mut self, window: HWND, command: u32) -> Result<(), String> {
        match command {
            0 => Ok(()),
            MENU_OPEN => self.open_weaver(window),
            MENU_OPEN_BROWSER => self.open_in_browser(window),
            MENU_START => {
                let started = self.supervisor.start()?;
                self.open_if_foreign(window, started)
            }
            MENU_STOP => self.supervisor.stop(),
            MENU_RESTART => {
                let restarted = self.supervisor.restart()?;
                self.open_if_foreign(window, restarted)
            }
            MENU_OPEN_LOGS => open_target(&self.supervisor.logs_dir().to_string_lossy()),
            MENU_TOGGLE_STARTUP => {
                if startup_enabled()? {
                    unregister_startup()
                } else {
                    self.enable_startup()
                }
            }
            MENU_EXIT => {
                // SAFETY: `window` is the live tray window for this state.
                unsafe { DestroyWindow(window) };
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn enable_startup(&self) -> Result<(), String> {
        let executable = std::env::current_exe()
            .map_err(|error| format!("failed to resolve weaver-tray.exe path: {error}"))?;
        register_startup(&executable)
    }

    // Tear down everything the tray owns. The app window goes first so its
    // WebView2 controller is closed while the apartment is still alive.
    unsafe fn shut_down(&mut self, window: HWND) {
        self.stop_queue_polling(window);
        if let Some(flyout) = self.flyout.take() {
            // SAFETY: The flyout belongs to this process and is not referenced
            // anywhere else once it is taken out of the state.
            unsafe { DestroyWindow(flyout) };
        }
        if let Some(app_window) = self.app_window.take() {
            // SAFETY: The window belongs to this process and is not referenced
            // anywhere else once it is taken out of the state.
            unsafe { DestroyWindow(app_window) };
        }
        // SAFETY: The icon belongs to this window and is being removed during teardown.
        unsafe { self.remove_icon(window) };
        if self.session_ending {
            let _ = self.supervisor.stop_within(SESSION_END_STOP_TIMEOUT);
            self.stop_adopted_server(SESSION_END_EXIT_STOP_POLICY);
        } else {
            let _ = self.supervisor.stop();
            self.stop_adopted_server(EXIT_STOP_POLICY);
        }
        self.supervisor.shutdown_logging();
    }

    // Stop the installed server answering on the tray's port when the tray
    // did not start it.
    //
    // The user may have opened a Weaver already on the port, and the
    // user cannot tell an adopted server from an owned one: both are "Weaver"
    // in the same window. Exiting the tray has to stop both, or a server left
    // behind by an earlier tray — one ended from Task Manager during a frozen
    // upgrade, typically — outlives every exit and holds the installed binary
    // open through the next upgrade. Only this installation's `weaver.exe` is
    // touched; anything else listening on the port is someone else's.
    fn stop_adopted_server(&self, policy: StopPolicy) {
        let Some(owner) = windows_process::listening_port_owner(self.supervisor.port()) else {
            return;
        };
        let Ok(install_dir) = installation_dir() else {
            return;
        };
        // The shared stop takes everything that matches but what it is told to
        // leave alone, so every other installed server is left alone; when the
        // port's owner is not among the installed servers, there is nothing to
        // stop.
        let names = [SERVER_EXECUTABLE];
        let others: Vec<u32> = find_product_processes(&names, &install_dir, &[])
            .into_iter()
            .filter(|&process_id| process_id != owner)
            .collect();
        let report = stop_product_processes(&names, &install_dir, &others, policy);
        if !report.all_stopped() {
            eprintln!("Weaver: could not stop the server the tray adopted (pid {owner})");
        }
    }
}

unsafe extern "system" fn window_proc(
    window: HWND,
    message: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    // SAFETY: The pointer was installed from a live Box immediately after window creation.
    let state = unsafe { GetWindowLongPtrW(window, GWLP_USERDATA) as *mut TrayState };
    if !state.is_null() {
        // SAFETY: The message loop serializes access to the state on this UI thread,
        // and nothing this function calls pumps messages, so no second borrow can
        // exist while this one is live.
        let state = unsafe { &mut *state };
        let result = match message {
            // The session is ending, or Restart Manager is closing the tray
            // for an installer (`ENDSESSION_CLOSEAPP` in `lparam`). Either
            // way the tray agrees: it has nothing unsaved, and refusing would
            // only turn into a files-in-use prompt or a blocked sign-out.
            WM_QUERYENDSESSION => return 1,
            // Answered by actually exiting, server included: once this
            // returns the process may be ended at any moment, and a server
            // left running would hold the installed binaries open. The
            // restart registration brings the tray back afterwards.
            WM_ENDSESSION => {
                if wparam != 0 {
                    state.session_ending = true;
                    // SAFETY: This is the live window associated with the tray state.
                    unsafe { DestroyWindow(window) };
                }
                return 0;
            }
            TRAY_CALLBACK_MESSAGE => tray_callback(state, window, wparam, lparam),
            OPEN_WINDOW_MESSAGE => state.open_weaver(window),
            // A second `--open`. Answered at once with whether it was taken;
            // the reading happens from the message it posts.
            WM_COPYDATA => {
                if lparam == 0 {
                    return 0;
                }
                // SAFETY: For WM_COPYDATA `lparam` points at a COPYDATASTRUCT
                // the system owns for the duration of the message.
                let data = unsafe { &*(lparam as *const COPYDATASTRUCT) };
                return LRESULT::from(state.receive_open_target(window, data));
            }
            OPEN_FILES_MESSAGE => state.open_received_targets(window),
            PAGE_SIGNAL_MESSAGE => {
                if let Some(signal) = PageSignal::from_wparam(wparam) {
                    state.page_signal(window, signal);
                }
                Ok(())
            }
            RESTART_MESSAGE => state.restart_requested_by_server(window),
            WEBVIEW_FAILED_MESSAGE => {
                state.webview_failed(window);
                Ok(())
            }
            WM_TIMER if wparam == FLYOUT_POLL_TIMER => {
                state.poll_queue(window);
                Ok(())
            }
            SHUTDOWN_MESSAGE => {
                // SAFETY: This is the live window associated with the tray state.
                unsafe { DestroyWindow(window) };
                Ok(())
            }
            WM_DESTROY => {
                // SAFETY: The tray owns every handle released here.
                unsafe { state.shut_down(window) };
                // SAFETY: Ends the GetMessageW loop in this process.
                unsafe { PostQuitMessage(0) };
                return 0;
            }
            _ => {
                // SAFETY: Default processing is required for messages the tray does not own.
                return unsafe { DefWindowProcW(window, message, wparam, lparam) };
            }
        };
        if let Err(error) = result {
            show_error("Weaver", &error);
        }
        return 0;
    }

    // SAFETY: The window has not yet had its state attached, so default handling is correct.
    unsafe { DefWindowProcW(window, message, wparam, lparam) }
}

// Decode one shell notification-icon callback.
//
// Under `NOTIFYICON_VERSION_4` the event is the low word of `lparam` and the
// icon id is the high word; under the legacy encoding the whole of `lparam` is
// the event and the high word is zero, so masking to the low word reads both.
// That matters because `NIM_SETVERSION` is allowed to fail.
//
// Left-click arrives as `WM_LBUTTONUP` on the legacy encoding and as
// `NIN_SELECT` on version 4, and right-click as `WM_RBUTTONUP` and
// `WM_CONTEXTMENU` respectively — and a version-4 shell sends both members of
// each pair per click. The legacy member is therefore only answered while the
// icon is actually on the legacy encoding. Answering both would run each
// action twice, and for the menu twice is not idempotent: `TrackPopupMenu`
// pumps messages, so the second callback would re-enter the menu under the
// first one.
fn tray_callback(
    state: &mut TrayState,
    window: HWND,
    wparam: WPARAM,
    lparam: LPARAM,
) -> Result<(), String> {
    match (lparam as u32) & 0xFFFF {
        WM_LBUTTONUP if state.version4 => Ok(()),
        WM_RBUTTONUP if state.version4 => Ok(()),
        WM_LBUTTONUP | NIN_SELECT | NIN_KEYSELECT => state.open_weaver(window),
        WM_RBUTTONUP | WM_CONTEXTMENU => state.show_menu(window),
        NIN_POPUPOPEN => {
            state.show_flyout(window, callback_anchor(wparam));
            Ok(())
        }
        NIN_POPUPCLOSE => {
            state.schedule_flyout_close();
            Ok(())
        }
        _ => Ok(()),
    }
}

// The screen point version 4 packs into `wparam`. The coordinates are signed:
// a monitor left of or above the primary one has negative ones.
fn callback_anchor(wparam: WPARAM) -> POINT {
    POINT {
        x: i32::from(wparam as u16 as i16),
        y: i32::from((wparam >> 16) as u16 as i16),
    }
}

// ---------------------------------------------------------------------------
// The app window
// ---------------------------------------------------------------------------

// What the app window owns on behalf of WebView2.
//
// The controller has to be reachable from the window procedure — it is what
// resizes the browser when the window resizes — and it has to be released
// before the window goes away, so the window itself owns it.
struct AppWindowState {
    controller: Option<ICoreWebView2Controller>,
}

// Create the app window, hidden and centred on the primary display.
//
// It stays hidden until WebView2 has something to show in it: a visible empty
// frame while the browser starts looks like a broken app.
fn create_app_window(width: i32, height: i32, title: &str) -> Result<HWND, String> {
    let class_name = wide(APP_WINDOW_CLASS);
    let title = wide(title);
    // The process is per-monitor-DPI-aware, so both the metrics below and the
    // window size are physical pixels. Scaling by the system DPI keeps the
    // logical default; WM_DPICHANGED re-fits the window if it then moves to a
    // monitor with a different density.
    // SAFETY: GetDpiForSystem has no failure mode.
    let dpi = unsafe { GetDpiForSystem() } as i32;
    let width = width * dpi / 96;
    let height = height * dpi / 96;
    // SAFETY: Both metrics are documented to be available on every display
    // configuration; a headless session reports zero, which centres at 0,0.
    let (screen_width, screen_height) =
        unsafe { (GetSystemMetrics(SM_CXSCREEN), GetSystemMetrics(SM_CYSCREEN)) };
    // A display smaller than the scaled default still gets a window it can
    // show whole.
    let width = if screen_width > 0 {
        width.min(screen_width)
    } else {
        width
    };
    let height = if screen_height > 0 {
        height.min(screen_height)
    } else {
        height
    };
    let x = ((screen_width - width) / 2).max(0);
    let y = ((screen_height - height) / 2).max(0);

    let state = Box::into_raw(Box::new(AppWindowState { controller: None }));
    // SAFETY: The class is registered, and the state pointer is handed to the
    // window procedure through WM_CREATE, which installs it as the window's
    // user data and takes ownership of it from there.
    let window = unsafe {
        CreateWindowExW(
            0,
            class_name.as_ptr(),
            title.as_ptr(),
            WS_OVERLAPPEDWINDOW,
            x,
            y,
            width,
            height,
            ptr::null_mut(),
            ptr::null_mut(),
            GetModuleHandleW(ptr::null()),
            state.cast::<c_void>(),
        )
    };
    if window.is_null() {
        // SAFETY: WM_CREATE never ran, so this function still owns the Box.
        unsafe { drop(Box::from_raw(state)) };
        return Err(format!(
            "failed to create the Weaver app window: {}",
            std::io::Error::last_os_error()
        ));
    }
    apply_window_chrome(window);
    Ok(window)
}

// Match the window chrome to the web UI: the caption bar in Weaver's
// background color, caption buttons in the matching light or dark style, and
// rounded corners while the window is not maximized (DWM squares them itself
// on maximize). Every attribute is best-effort — Windows 10's DWM rejects
// the newer ones, and the stock chrome is an acceptable fallback.
fn apply_window_chrome(window: HWND) {
    let dark = !apps_use_light_theme();
    let dark_mode: i32 = i32::from(dark);
    let (background, text) = if dark {
        (CAPTION_DARK_BACKGROUND, CAPTION_DARK_TEXT)
    } else {
        (CAPTION_LIGHT_BACKGROUND, CAPTION_LIGHT_TEXT)
    };
    let corners = DWMWCP_ROUND;
    // SAFETY: Every call passes a pointer to a live local together with that
    // local's exact size; DWM copies the value before returning.
    unsafe {
        DwmSetWindowAttribute(
            window,
            DWMWA_USE_IMMERSIVE_DARK_MODE as u32,
            (&dark_mode as *const i32).cast(),
            std::mem::size_of::<i32>() as u32,
        );
        DwmSetWindowAttribute(
            window,
            DWMWA_CAPTION_COLOR as u32,
            (&background as *const u32).cast(),
            std::mem::size_of::<u32>() as u32,
        );
        DwmSetWindowAttribute(
            window,
            DWMWA_TEXT_COLOR as u32,
            (&text as *const u32).cast(),
            std::mem::size_of::<u32>() as u32,
        );
        DwmSetWindowAttribute(
            window,
            DWMWA_WINDOW_CORNER_PREFERENCE as u32,
            (&corners as *const i32).cast(),
            std::mem::size_of::<i32>() as u32,
        );
    }
}

// Whether Windows is set to light app mode. The web UI follows the same
// switch through `prefers-color-scheme`, so the chrome tracking it keeps the
// caption and the page in one theme. A missing value means light, matching
// Windows' own default.
fn apps_use_light_theme() -> bool {
    let mut key: HKEY = ptr::null_mut();
    let key_path = wide("Software\\Microsoft\\Windows\\CurrentVersion\\Themes\\Personalize");
    // SAFETY: The registry path and output key pointer are valid for the call.
    let status = unsafe {
        RegOpenKeyExW(
            HKEY_CURRENT_USER,
            key_path.as_ptr(),
            0,
            KEY_QUERY_VALUE,
            &mut key,
        )
    };
    if status != 0 {
        return true;
    }
    let value_name = wide("AppsUseLightTheme");
    let mut value: u32 = 1;
    let mut size = std::mem::size_of::<u32>() as u32;
    // SAFETY: The key is open, and the buffer and size describe the same
    // four-byte local.
    let status = unsafe {
        RegQueryValueExW(
            key,
            value_name.as_ptr(),
            ptr::null(),
            ptr::null_mut(),
            (&mut value as *mut u32).cast(),
            &mut size,
        )
    };
    // SAFETY: This function owns the registry handle returned above.
    unsafe { RegCloseKey(key) };
    status != 0 || value != 0
}

// Whether Ctrl is held right now. The high bit of the key state is the one
// that means "down"; the low bit is the toggle state, which Ctrl does not have.
fn control_is_down() -> bool {
    // SAFETY: GetKeyState has no failure mode.
    (unsafe { GetKeyState(i32::from(VK_CONTROL)) } as u16) & 0x8000 != 0
}

fn show_and_focus(window: HWND) {
    // SAFETY: The window belongs to this process and is still alive; both
    // calls are no-ops on a window that is already visible and focused.
    unsafe {
        ShowWindow(window, SW_SHOW);
        SetForegroundWindow(window);
    }
}

// Ask WebView2 for an environment and a controller for `window`.
//
// Both steps are asynchronous. The completion handlers run from the tray's
// own message loop, so they can safely reach back into the window's state —
// but not into the tray's, which is why a failure is reported by posting a
// message rather than by touching `TrayState` from here.
fn start_webview(
    tray_window: HWND,
    window: HWND,
    user_data_folder: &Path,
    url: String,
    origin: String,
    gate: PortGate,
) -> Result<(), String> {
    let user_data_folder = wide(&user_data_folder.to_string_lossy());
    let handler = CreateCoreWebView2EnvironmentCompletedHandler::create(Box::new(
        move |result, environment| {
            let environment = match (result, environment) {
                (Ok(()), Some(environment)) => environment,
                (Err(error), _) => {
                    report_webview_failure(tray_window, &format!("WebView2 failed: {error}"));
                    return Ok(());
                }
                (Ok(()), None) => {
                    report_webview_failure(tray_window, "WebView2 returned no environment");
                    return Ok(());
                }
            };

            let gate = gate.clone();
            let controller_handler = CreateCoreWebView2ControllerCompletedHandler::create(
                Box::new(move |result, controller| {
                    let controller = match (result, controller) {
                        (Ok(()), Some(controller)) => controller,
                        (Err(error), _) => {
                            report_webview_failure(
                                tray_window,
                                &format!("WebView2 failed: {error}"),
                            );
                            return Ok(());
                        }
                        (Ok(()), None) => {
                            report_webview_failure(tray_window, "WebView2 returned no controller");
                            return Ok(());
                        }
                    };
                    if let Err(error) =
                        attach_controller(tray_window, window, &controller, &url, &origin, &gate)
                    {
                        report_webview_failure(tray_window, &format!("WebView2 failed: {error}"));
                    }
                    Ok(())
                }),
            );

            // SAFETY: `window` is a live top-level window owned by this thread.
            if let Err(error) = unsafe {
                environment.CreateCoreWebView2Controller(to_com_hwnd(window), &controller_handler)
            } {
                report_webview_failure(tray_window, &format!("WebView2 failed: {error}"));
            }
            Ok(())
        },
    ));

    // SAFETY: Both wide strings live until the call returns, and the handler is
    // reference counted by WebView2 for as long as it needs it.
    unsafe {
        CreateCoreWebView2EnvironmentWithOptions(
            PCWSTR::null(),
            PCWSTR(user_data_folder.as_ptr()),
            None::<&ICoreWebView2EnvironmentOptions>,
            &handler,
        )
    }
    .map_err(|error| format!("the WebView2 runtime could not be started: {error}"))
}

// Wire a freshly created controller into the app window and navigate it.
fn attach_controller(
    tray_window: HWND,
    window: HWND,
    controller: &ICoreWebView2Controller,
    url: &str,
    origin: &str,
    gate: &PortGate,
) -> windows::core::Result<()> {
    // SAFETY: The pointer was installed by WM_CREATE and is cleared by
    // WM_DESTROY, so a null here means the window is already gone.
    let state = unsafe { GetWindowLongPtrW(window, GWLP_USERDATA) as *mut AppWindowState };
    if state.is_null() {
        // SAFETY: Nothing else has a reference to this controller yet.
        unsafe { controller.Close() }?;
        return Ok(());
    }

    // SAFETY: The controller was just created and belongs to this window.
    unsafe {
        controller.SetBounds(client_rect(window))?;
        controller.SetIsVisible(true)?;
    }
    // SAFETY: As above.
    let webview = unsafe { controller.CoreWebView2() }?;

    let external_origin = origin.to_string();
    let gate = gate.clone();
    let navigation_handler =
        NavigationStartingEventHandler::create(Box::new(move |_webview, arguments| {
            let Some(arguments) = arguments else {
                return Ok(());
            };
            // SAFETY: The URI is owned by the event arguments until it is read
            // out into COM task memory, which CoTaskMemPWSTR then frees.
            let uri = unsafe {
                let mut uri = PWSTR::null();
                arguments.Uri(&mut uri)?;
                CoTaskMemPWSTR::from(uri).to_string()
            };
            if shared::opens_in_external_browser(&external_origin, &uri) {
                // SAFETY: Cancelling is only valid from inside this event.
                unsafe { arguments.SetCancel(true) }?;
                let _ = open_target(&uri);
            } else if shared::http_origin(&uri)
                .is_some_and(|origin| origin.eq_ignore_ascii_case(&external_origin))
                && gate.refuses()
            {
                // SAFETY: As above.
                unsafe { arguments.SetCancel(true) }?;
                post_page_signal(tray_window, PageSignal::Refused);
            } else {
                // The new document has no listener until it says so.
                post_page_signal(tray_window, PageSignal::NotReady);
            }
            Ok(())
        }));
    // What the app's own document posts through `window.weaverDesktop`.
    let page_origin = origin.to_string();
    let message_handler =
        WebMessageReceivedEventHandler::create(Box::new(move |_webview, arguments| {
            let Some(arguments) = arguments else {
                return Ok(());
            };
            // SAFETY: Both strings are owned by the event arguments until read
            // out into COM task memory, which CoTaskMemPWSTR then frees.
            let source = unsafe {
                let mut source = PWSTR::null();
                arguments.Source(&mut source)?;
                CoTaskMemPWSTR::from(source).to_string()
            };
            let from_app = shared::http_origin(&source)
                .is_some_and(|origin| origin.eq_ignore_ascii_case(&page_origin));
            if !from_app {
                return Ok(());
            }
            // SAFETY: As above. A message that is not a string is ignored.
            let Ok(text) = (unsafe {
                let mut text = PWSTR::null();
                arguments
                    .TryGetWebMessageAsString(&mut text)
                    .map(|()| CoTaskMemPWSTR::from(text).to_string())
            }) else {
                return Ok(());
            };
            match parse_page_message(&text) {
                Some(PageMessage::Ready) => post_page_signal(tray_window, PageSignal::Ready),
                Some(PageMessage::MakeDefaultUsenet | PageMessage::MakeDefaultAll) => {
                    post_page_signal(tray_window, PageSignal::MakeDefault);
                }
                None => {}
            }
            Ok(())
        }));
    let script_added = AddScriptToExecuteOnDocumentCreatedCompletedHandler::create(Box::new(
        |_result, _id| Ok(()),
    ));
    let new_window_handler =
        NewWindowRequestedEventHandler::create(Box::new(move |_webview, arguments| {
            let Some(arguments) = arguments else {
                return Ok(());
            };
            // SAFETY: As above.
            let uri = unsafe {
                let mut uri = PWSTR::null();
                arguments.Uri(&mut uri)?;
                CoTaskMemPWSTR::from(uri).to_string()
            };
            // Every `target="_blank"` leaves the app: the app window is one
            // window, and a second frameless WebView2 with no chrome would be
            // a worse browser than the user's own. Only an `http`/`https`
            // link is opened; any other scheme is dropped.
            // SAFETY: Marking the request handled is only valid from inside
            // this event.
            unsafe { arguments.SetHandled(true) }?;
            if shared::is_http_url(&uri) {
                let _ = open_target(&uri);
            }
            Ok(())
        }));

    // Ctrl+W hides the window, the same as its close button. WebView2 offers
    // the host every accelerator before the page sees it; without this the page
    // swallows the keystroke and the shortcut works only while the window
    // itself has focus.
    let accelerator_handler =
        AcceleratorKeyPressedEventHandler::create(Box::new(move |_controller, arguments| {
            let Some(arguments) = arguments else {
                return Ok(());
            };
            // SAFETY: Both values are read out of the event arguments while the
            // event is being delivered.
            let (kind, key) = unsafe {
                let mut kind = COREWEBVIEW2_KEY_EVENT_KIND::default();
                arguments.KeyEventKind(&mut kind)?;
                let mut key = 0u32;
                arguments.VirtualKey(&mut key)?;
                (kind, key)
            };
            let pressed = kind == COREWEBVIEW2_KEY_EVENT_KIND_KEY_DOWN
                || kind == COREWEBVIEW2_KEY_EVENT_KIND_SYSTEM_KEY_DOWN;
            if pressed && key == HIDE_WINDOW_VIRTUAL_KEY && control_is_down() {
                // SAFETY: Marking the key handled is only valid from inside
                // this event.
                unsafe { arguments.SetHandled(true) }?;
                // The window hides itself from WM_CLOSE, so the button, Alt+F4
                // and this all end in the same place.
                // SAFETY: The window is owned by this thread, which is the one
                // this callback is delivered on.
                unsafe { PostMessageW(window, WM_CLOSE, 0, 0) };
            }
            Ok(())
        }));

    // SAFETY: The webview and the controller outlive the handlers they
    // reference count.
    unsafe {
        let mut token = 0;
        webview.add_NavigationStarting(&navigation_handler, &mut token)?;
        let mut token = 0;
        webview.add_NewWindowRequested(&new_window_handler, &mut token)?;
        let mut token = 0;
        webview.add_WebMessageReceived(&message_handler, &mut token)?;
        webview.AddScriptToExecuteOnDocumentCreated(
            &windows::core::HSTRING::from(PAGE_BRIDGE_SCRIPT),
            &script_added,
        )?;
        let mut token = 0;
        controller.add_AcceleratorKeyPressed(&accelerator_handler, &mut token)?;
        webview.Navigate(&windows::core::HSTRING::from(url))?;
    }

    // SAFETY: The state pointer is valid and this thread is the only one that
    // reaches it.
    unsafe { (*state).controller = Some(controller.clone()) };
    show_and_focus(window);
    Ok(())
}

// What the page told the tray or a navigation came to, carried in
// `PAGE_SIGNAL_MESSAGE`'s `wparam`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PageSignal {
    NotReady,
    Ready,
    MakeDefault,
    // The page was not loaded: a foreign listener holds the port.
    Refused,
}

impl PageSignal {
    fn wparam(self) -> WPARAM {
        match self {
            Self::NotReady => 0,
            Self::Ready => 1,
            Self::MakeDefault => 2,
            Self::Refused => 3,
        }
    }

    fn from_wparam(wparam: WPARAM) -> Option<Self> {
        [
            Self::NotReady,
            Self::Ready,
            Self::MakeDefault,
            Self::Refused,
        ]
        .into_iter()
        .find(|signal| signal.wparam() == wparam)
    }
}

// Windows lets an app open its default-apps page; it does not let an app
// make itself the default.
const DEFAULT_APPS_SETTINGS: &str = "ms-settings:defaultapps?registeredAppMachine=Weaver";

// `window.weaverDesktop`, defined before any of the page's own scripts run,
// over the WebView2 message channel.
const PAGE_BRIDGE_SCRIPT: &str = r#"(() => {
  const view = window.chrome?.webview;
  if (!view || window.weaverDesktop) return;
  Object.defineProperty(window, "weaverDesktop", {
    value: Object.freeze({
      platform: "windows",
      postMessage(message) {
        view.postMessage(String(message));
      },
      addEventListener(type, listener) {
        if (type === "message" && typeof listener === "function") {
          view.addEventListener("message", (event) => listener({ data: event.data }));
        }
      },
    }),
  });
})();"#;

fn post_page_signal(tray_window: HWND, signal: PageSignal) {
    // SAFETY: The tray window is owned by this thread and outlives every
    // WebView2 callback, which are all delivered to this thread's message loop.
    unsafe { PostMessageW(tray_window, PAGE_SIGNAL_MESSAGE, signal.wparam(), 0) };
}

// The webview in the app window, once its controller is attached.
fn app_webview(window: HWND) -> Option<ICoreWebView2> {
    // SAFETY: The pointer was installed by WM_CREATE and is cleared by
    // WM_DESTROY; this thread is the only one that reaches it.
    let state = unsafe { GetWindowLongPtrW(window, GWLP_USERDATA) as *mut AppWindowState };
    if state.is_null() {
        return None;
    }
    // SAFETY: As above.
    let controller = unsafe { (*state).controller.clone() }?;
    // SAFETY: The controller belongs to this window.
    unsafe { controller.CoreWebView2() }.ok()
}

fn report_webview_failure(tray_window: HWND, message: &str) {
    eprintln!("Weaver: {message}");
    // SAFETY: The tray window is owned by this thread and outlives every
    // WebView2 callback, which are all delivered to this thread's message loop.
    unsafe { PostMessageW(tray_window, WEBVIEW_FAILED_MESSAGE, 0, 0) };
}

fn client_rect(window: HWND) -> ComRect {
    let mut rect = RECT::default();
    // SAFETY: `rect` is writable storage and the window belongs to this process.
    unsafe { GetClientRect(window, &mut rect) };
    ComRect {
        left: 0,
        top: 0,
        right: rect.right,
        bottom: rect.bottom,
    }
}

fn to_com_hwnd(window: HWND) -> ComHwnd {
    ComHwnd(window.cast::<c_void>())
}

unsafe extern "system" fn app_window_proc(
    window: HWND,
    message: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    if message == WM_CREATE {
        // SAFETY: `lparam` is the CREATESTRUCTW the system built for this
        // window, and its creation parameter is the Box leaked in
        // `create_app_window`.
        unsafe {
            let create = &*(lparam as *const CREATESTRUCTW);
            SetWindowLongPtrW(window, GWLP_USERDATA, create.lpCreateParams as _);
        }
        // SAFETY: Default processing completes window creation.
        return unsafe { DefWindowProcW(window, message, wparam, lparam) };
    }

    // SAFETY: The pointer was installed by WM_CREATE above.
    let state = unsafe { GetWindowLongPtrW(window, GWLP_USERDATA) as *mut AppWindowState };
    if state.is_null() {
        // SAFETY: Messages before WM_CREATE and after WM_DESTROY get default handling.
        return unsafe { DefWindowProcW(window, message, wparam, lparam) };
    }

    match message {
        WM_SIZE => {
            // SAFETY: The state pointer is valid and this is the only thread
            // that reads it.
            if let Some(controller) = unsafe { (*state).controller.as_ref() } {
                // SAFETY: The controller belongs to this window.
                let _ = unsafe { controller.SetBounds(client_rect(window)) };
            }
            0
        }
        WM_DPICHANGED => {
            // The system hands us the frame the window should occupy on the
            // display it moved to; anything else leaves the window the wrong
            // physical size on a mixed-DPI desktop.
            // SAFETY: On WM_DPICHANGED `lparam` points at a RECT owned by the
            // system for the duration of the message.
            unsafe {
                let suggested = &*(lparam as *const RECT);
                SetWindowPos(
                    window,
                    ptr::null_mut(),
                    suggested.left,
                    suggested.top,
                    suggested.right - suggested.left,
                    suggested.bottom - suggested.top,
                    SWP_NOZORDER | SWP_NOACTIVATE,
                );
            }
            0
        }
        // Ctrl+W with the page focused is answered by the webview's own
        // accelerator handler; this is the same shortcut for every other focus
        // the window can have, and both end in WM_CLOSE.
        WM_KEYDOWN if wparam as u32 == HIDE_WINDOW_VIRTUAL_KEY && control_is_down() => {
            // SAFETY: The window is owned by this thread.
            unsafe { PostMessageW(window, WM_CLOSE, 0, 0) };
            0
        }
        WM_CLOSE => {
            // The tray keeps running, so closing the window hides it. The
            // browser process, the session and the scroll position all
            // survive, which is what makes reopening instant.
            // SAFETY: The window belongs to this process.
            unsafe { ShowWindow(window, SW_HIDE) };
            0
        }
        WM_DESTROY => {
            // SAFETY: The Box was leaked in `create_app_window` and installed
            // by WM_CREATE; this is the only place that takes it back.
            unsafe {
                SetWindowLongPtrW(window, GWLP_USERDATA, 0);
                let state = Box::from_raw(state);
                if let Some(controller) = state.controller.as_ref() {
                    let _ = controller.Close();
                }
            }
            0
        }
        _ => {
            // SAFETY: Default processing is required for everything else.
            unsafe { DefWindowProcW(window, message, wparam, lparam) }
        }
    }
}

// ---------------------------------------------------------------------------
// The hover flyout
// ---------------------------------------------------------------------------

// What the flyout window owns: the snapshot it draws, and the fonts and
// measurements it draws it with.
//
// The tray writes the snapshot in and then invalidates the window; it never
// holds a reference to this across a call that could reach the window
// procedure, which is what keeps the two from aliasing it.
struct FlyoutState {
    content: PopoverContent,
    fonts: FlyoutFonts,
    metrics: FlyoutMetrics,
}

struct FlyoutFonts {
    status: HFONT,
    name: HFONT,
    detail: HFONT,
}

// Every distance the flyout is laid out with, in physical pixels for the
// display it was created on.
#[derive(Clone, Copy)]
struct FlyoutMetrics {
    width: i32,
    padding: i32,
    block_gap: i32,
    row_gap: i32,
    bar: i32,
    icon_gap: i32,
    status_line: i32,
    name_line: i32,
    detail_line: i32,
}

// One drawn element. Rows past the end of the queue produce no block at all,
// which is what takes them out of the height as well as out of the paint.
enum FlyoutBlock<'a> {
    Status(&'a str),
    Message(&'a str),
    Row(&'a QueueRow),
}

impl FlyoutBlock<'_> {
    fn height(&self, metrics: &FlyoutMetrics) -> i32 {
        match self {
            Self::Status(_) => metrics.status_line,
            Self::Message(_) => metrics.detail_line,
            Self::Row(_) => {
                metrics.name_line
                    + metrics.row_gap
                    + metrics.bar
                    + metrics.row_gap
                    + metrics.detail_line
            }
        }
    }
}

fn flyout_blocks(content: &PopoverContent) -> Vec<FlyoutBlock<'_>> {
    let mut blocks = Vec::new();
    if let Some(status) = content.status.as_deref() {
        blocks.push(FlyoutBlock::Status(status));
    }
    if let Some(message) = content.message.as_deref() {
        blocks.push(FlyoutBlock::Message(message));
    }
    blocks.extend(
        content
            .rows
            .iter()
            .take(shared::POPOVER_ROWS)
            .map(FlyoutBlock::Row),
    );
    blocks
}

fn flyout_height(content: &PopoverContent, metrics: &FlyoutMetrics) -> i32 {
    let blocks = flyout_blocks(content);
    let blocks_height: i32 = blocks.iter().map(|block| block.height(metrics)).sum();
    let gaps = metrics.block_gap * (blocks.len().saturating_sub(1)) as i32;
    metrics.padding * 2 + blocks_height + gaps
}

// Create the flyout, hidden, sized to nothing. Every later show sizes it to
// the snapshot it is about to draw.
fn create_flyout_window() -> Result<HWND, String> {
    let class_name = wide(FLYOUT_WINDOW_CLASS);
    // The process is per-monitor-DPI-aware, so every metric below is in
    // physical pixels and has to be scaled. The system DPI is the one
    // `create_app_window` scales by; the notification area lives on the primary
    // display, which is the display that DPI describes.
    // SAFETY: GetDpiForSystem has no failure mode.
    let dpi = unsafe { GetDpiForSystem() } as i32;
    let (fonts, metrics) = flyout_metrics(dpi);
    let state = Box::into_raw(Box::new(FlyoutState {
        content: PopoverContent {
            status: None,
            rows: Vec::new(),
            message: Some(FLYOUT_PLACEHOLDER.to_string()),
        },
        fonts,
        metrics,
    }));

    // `WS_EX_NOACTIVATE` is what makes this a surface rather than a window: it
    // never takes focus, so the window the user was typing in keeps it, and the
    // notification icon does not lose its own hover state to it.
    // SAFETY: The class is registered, and the state pointer is handed to the
    // window procedure through WM_CREATE, which takes ownership of it.
    let window = unsafe {
        CreateWindowExW(
            WS_EX_TOOLWINDOW | WS_EX_TOPMOST | WS_EX_NOACTIVATE,
            class_name.as_ptr(),
            ptr::null(),
            WS_POPUP,
            0,
            0,
            metrics.width,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            GetModuleHandleW(ptr::null()),
            state.cast::<c_void>(),
        )
    };
    if window.is_null() {
        // SAFETY: WM_CREATE never ran, so this function still owns the Box.
        unsafe { drop(Box::from_raw(state)) };
        return Err(format!(
            "failed to create the Weaver flyout window: {}",
            std::io::Error::last_os_error()
        ));
    }

    // Rounded corners, so the flyout reads as one of Windows 11's own surfaces.
    // Best-effort, exactly like the app window's chrome: Windows 10's DWM
    // rejects the attribute and leaves square corners, which is acceptable.
    let corners = DWMWCP_ROUND;
    // SAFETY: The pointer and size describe the same live local, which DWM
    // copies before returning.
    unsafe {
        DwmSetWindowAttribute(
            window,
            DWMWA_WINDOW_CORNER_PREFERENCE as u32,
            (&corners as *const i32).cast(),
            std::mem::size_of::<i32>() as u32,
        );
    }
    Ok(window)
}

// The fonts and distances the flyout draws with on a display of `dpi`.
//
// `SystemParametersInfoForDpi` returns the shell's own message font already
// scaled for that density, which is what makes the flyout read as part of
// Windows rather than as an application's idea of a tooltip. The bold status
// line and the dimmer detail line are that font at the macOS popover's
// weights and relative sizes.
fn flyout_metrics(dpi: i32) -> (FlyoutFonts, FlyoutMetrics) {
    let mut non_client = NONCLIENTMETRICSW {
        cbSize: std::mem::size_of::<NONCLIENTMETRICSW>() as u32,
        ..Default::default()
    };
    // SAFETY: The pointer and `cbSize` describe the same live local.
    let described = unsafe {
        SystemParametersInfoForDpi(
            SPI_GETNONCLIENTMETRICS,
            non_client.cbSize,
            (&mut non_client as *mut NONCLIENTMETRICSW).cast::<c_void>(),
            0,
            dpi as u32,
        )
    };
    let base = if described == 0 {
        // A shell that will not describe itself still gets a flyout, in the
        // default UI font at the size the message font usually is.
        LOGFONTW {
            lfHeight: -(12 * dpi / 96),
            ..Default::default()
        }
    } else {
        non_client.lfMessageFont
    };

    let mut bold = base;
    bold.lfWeight = FW_BOLD as i32;
    let mut small = base;
    // The macOS popover's 11-point detail line against its 13-point title.
    small.lfHeight = base.lfHeight * 11 / 13;

    // SAFETY: Each LOGFONTW is a live local for the duration of its call, and
    // the returned fonts are owned by the flyout until WM_DESTROY.
    let fonts = unsafe {
        FlyoutFonts {
            status: CreateFontIndirectW(&bold),
            name: CreateFontIndirectW(&base),
            detail: CreateFontIndirectW(&small),
        }
    };

    // A font that could not be created measures nothing, so the line heights
    // fall back to the nominal cell height for the requested size.
    let nominal = |height: i32| (height.abs() * 4 / 3).max(1);
    let metrics = FlyoutMetrics {
        width: scale(FLYOUT_WIDTH, dpi),
        padding: scale(FLYOUT_PADDING, dpi),
        block_gap: scale(FLYOUT_BLOCK_GAP, dpi),
        row_gap: scale(FLYOUT_ROW_GAP, dpi),
        bar: scale(FLYOUT_BAR_HEIGHT, dpi),
        icon_gap: scale(FLYOUT_ICON_GAP, dpi),
        status_line: line_height(fonts.status, nominal(bold.lfHeight)),
        name_line: line_height(fonts.name, nominal(base.lfHeight)),
        detail_line: line_height(fonts.detail, nominal(small.lfHeight)),
    };
    (fonts, metrics)
}

fn scale(value: i32, dpi: i32) -> i32 {
    value * dpi / 96
}

// How tall one line of `font` is, measured in a device context of its own.
fn line_height(font: HFONT, fallback: i32) -> i32 {
    if font.is_null() {
        return fallback;
    }
    // SAFETY: The memory device context is created and released here, and the
    // font is selected out of it before it is.
    let measured = unsafe {
        let device = CreateCompatibleDC(ptr::null_mut());
        if device.is_null() {
            return fallback;
        }
        let previous = SelectObject(device, font);
        let mut text = TEXTMETRICW::default();
        let described = GetTextMetricsW(device, &mut text);
        SelectObject(device, previous);
        DeleteDC(device);
        if described == 0 { 0 } else { text.tmHeight }
    };
    if measured > 0 { measured } else { fallback }
}

// The size the flyout's current snapshot needs.
//
// The borrow of the window's state ends before the caller moves or repaints
// the window, so nothing the window procedure does can alias it.
fn flyout_size(flyout: HWND) -> Option<(i32, i32)> {
    // SAFETY: The pointer was installed by WM_CREATE and cleared by WM_DESTROY,
    // so a null here means the window is already gone.
    let state = unsafe { GetWindowLongPtrW(flyout, GWLP_USERDATA) as *const FlyoutState };
    if state.is_null() {
        return None;
    }
    // SAFETY: As above, and this thread is the only one that reaches it.
    let state = unsafe { &*state };
    Some((
        state.metrics.width,
        flyout_height(&state.content, &state.metrics),
    ))
}

fn set_flyout_content(flyout: HWND, content: PopoverContent) {
    // SAFETY: As in `flyout_size`.
    let state = unsafe { GetWindowLongPtrW(flyout, GWLP_USERDATA) as *mut FlyoutState };
    if state.is_null() {
        return;
    }
    // SAFETY: As above. The write is over before anything can repaint.
    unsafe { (*state).content = content };
}

// Put the flyout beside the notification icon, inside the work area of the
// monitor the pointer is on.
//
// Above the icon when there is room — the taskbar is at the bottom of nearly
// every desktop — and below it otherwise, which is what a taskbar docked to
// the top needs. `Shell_NotifyIconGetRect` knows where the icon actually is,
// including inside the overflow flyout; the callback's own anchor point is the
// fallback for the shells that will not say.
fn position_flyout(flyout: HWND, anchor: POINT, icon: Option<RECT>, width: i32, height: i32) {
    let gap = icon_gap(flyout);
    let (center, above, below) = match icon {
        Some(rect) => ((rect.left + rect.right) / 2, rect.top, rect.bottom),
        None => (anchor.x, anchor.y, anchor.y),
    };
    let work = work_area(anchor);
    let x = (center - width / 2).clamp(work.left, (work.right - width).max(work.left));
    let above_y = above - gap - height;
    let y = if above_y >= work.top {
        above_y
    } else {
        (below + gap).min((work.bottom - height).max(work.top))
    };
    // SAFETY: The flyout is a live window owned by this thread, and
    // `SWP_NOACTIVATE` keeps the focused window focused.
    unsafe { SetWindowPos(flyout, HWND_TOPMOST, x, y, width, height, SWP_NOACTIVATE) };
}

fn icon_gap(flyout: HWND) -> i32 {
    // SAFETY: As in `flyout_size`.
    let state = unsafe { GetWindowLongPtrW(flyout, GWLP_USERDATA) as *const FlyoutState };
    if state.is_null() {
        return FLYOUT_ICON_GAP;
    }
    // SAFETY: As above.
    unsafe { (*state).metrics.icon_gap }
}

fn work_area(point: POINT) -> RECT {
    // SAFETY: `MONITOR_DEFAULTTONEAREST` never returns null for a live desktop,
    // and the output structure describes its own size.
    let described = unsafe {
        let monitor = MonitorFromPoint(point, MONITOR_DEFAULTTONEAREST);
        let mut info = MONITORINFO {
            cbSize: std::mem::size_of::<MONITORINFO>() as u32,
            ..Default::default()
        };
        (!monitor.is_null() && GetMonitorInfoW(monitor, &mut info) != 0).then_some(info.rcWork)
    };
    described.unwrap_or_else(|| {
        // SAFETY: Both metrics are available on every display configuration.
        let (width, height) =
            unsafe { (GetSystemMetrics(SM_CXSCREEN), GetSystemMetrics(SM_CYSCREEN)) };
        RECT {
            left: 0,
            top: 0,
            right: width,
            bottom: height,
        }
    })
}

// Where the shell is currently drawing this process's notification icon.
fn tray_icon_rect(tray_window: HWND) -> Option<RECT> {
    let identifier = NOTIFYICONIDENTIFIER {
        cbSize: std::mem::size_of::<NOTIFYICONIDENTIFIER>() as u32,
        hWnd: tray_window,
        uID: TRAY_ICON_ID,
        ..Default::default()
    };
    let mut rect = RECT::default();
    // SAFETY: Both structures are live locals for the duration of the call.
    let status = unsafe { Shell_NotifyIconGetRect(&identifier, &mut rect) };
    (status == 0).then_some(rect)
}

// The flyout's colors, from the same caption tokens as the app window's
// chrome, so the two surfaces are one theme.
struct FlyoutTheme {
    background: u32,
    text: u32,
    dim: u32,
    bar_track: u32,
    bar_fill: u32,
}

impl FlyoutTheme {
    fn current() -> Self {
        let (background, text) = if apps_use_light_theme() {
            (CAPTION_LIGHT_BACKGROUND, CAPTION_LIGHT_TEXT)
        } else {
            (CAPTION_DARK_BACKGROUND, CAPTION_DARK_TEXT)
        };
        // The bar is the text color at two intensities rather than an accent of
        // its own: five of them stacked in a 300-pixel surface is a lot of
        // color for a glance.
        Self {
            background,
            text,
            dim: blend(text, background, 55),
            bar_track: blend(text, background, 18),
            bar_fill: blend(text, background, 80),
        }
    }
}

// Mix two colors channel by channel; `weight` is the percentage of
// `foreground` in the result. COLORREF byte order is 0x00BBGGRR, so the
// channels are taken and put back in that same order.
fn blend(foreground: u32, background: u32, weight: u32) -> u32 {
    let weight = weight.min(100);
    let mut mixed = 0u32;
    for shift in [0u32, 8, 16] {
        let front = (foreground >> shift) & 0xFF;
        let back = (background >> shift) & 0xFF;
        mixed |= ((front * weight + back * (100 - weight)) / 100) << shift;
    }
    mixed
}

unsafe extern "system" fn flyout_window_proc(
    window: HWND,
    message: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    if message == WM_CREATE {
        // SAFETY: `lparam` is the CREATESTRUCTW the system built for this
        // window, and its creation parameter is the Box leaked in
        // `create_flyout_window`.
        unsafe {
            let create = &*(lparam as *const CREATESTRUCTW);
            SetWindowLongPtrW(window, GWLP_USERDATA, create.lpCreateParams as _);
        }
        // SAFETY: Default processing completes window creation.
        return unsafe { DefWindowProcW(window, message, wparam, lparam) };
    }

    // SAFETY: The pointer was installed by WM_CREATE above.
    let state = unsafe { GetWindowLongPtrW(window, GWLP_USERDATA) as *mut FlyoutState };
    if state.is_null() {
        // SAFETY: Messages before WM_CREATE and after WM_DESTROY get default handling.
        return unsafe { DefWindowProcW(window, message, wparam, lparam) };
    }

    match message {
        // Every pixel is painted below, so erasing first would only flash the
        // background between the two.
        WM_ERASEBKGND => 1,
        WM_PAINT => {
            // SAFETY: The state pointer is valid, this thread is the only one
            // that reaches it, and painting pumps no messages, so nothing can
            // take a second reference while this one is live.
            unsafe { paint_flyout(window, &*state) };
            0
        }
        // The pointer is inside the flyout, so the close the icon asked for is
        // cancelled — and the flyout has to ask to be told when the pointer
        // leaves again, which only TrackMouseEvent arranges.
        WM_MOUSEMOVE => {
            let mut track = TRACKMOUSEEVENT {
                cbSize: std::mem::size_of::<TRACKMOUSEEVENT>() as u32,
                dwFlags: TME_LEAVE,
                hwndTrack: window,
                dwHoverTime: 0,
            };
            // SAFETY: The window is live and `track` is writable storage for
            // the call.
            unsafe {
                KillTimer(window, FLYOUT_CLOSE_TIMER);
                TrackMouseEvent(&mut track);
            }
            0
        }
        WM_MOUSELEAVE => {
            // SAFETY: The window is live and the timer id is private to it.
            unsafe { SetTimer(window, FLYOUT_CLOSE_TIMER, FLYOUT_CLOSE_GRACE_MS, None) };
            0
        }
        WM_TIMER if wparam == FLYOUT_CLOSE_TIMER => {
            // Hidden, not destroyed: the next hover reuses the window and the
            // fonts it already measured. The tray's own poll timer notices the
            // window is gone from the screen and stops asking the server.
            // SAFETY: The window is live and owns this timer.
            unsafe {
                KillTimer(window, FLYOUT_CLOSE_TIMER);
                ShowWindow(window, SW_HIDE);
            }
            0
        }
        WM_DESTROY => {
            // SAFETY: The Box was leaked in `create_flyout_window` and
            // installed by WM_CREATE; this is the only place that takes it
            // back, and the fonts belong to it.
            unsafe {
                SetWindowLongPtrW(window, GWLP_USERDATA, 0);
                KillTimer(window, FLYOUT_CLOSE_TIMER);
                let state = Box::from_raw(state);
                DeleteObject(state.fonts.status);
                DeleteObject(state.fonts.name);
                DeleteObject(state.fonts.detail);
            }
            0
        }
        _ => {
            // SAFETY: Default processing is required for everything else.
            unsafe { DefWindowProcW(window, message, wparam, lparam) }
        }
    }
}

// Paint the flyout through a bitmap of its own.
//
// The flyout repaints under the pointer every time a fetch answers, and a
// surface drawn straight onto the screen flashes its background once per
// repaint.
unsafe fn paint_flyout(window: HWND, state: &FlyoutState) {
    let mut paint = PAINTSTRUCT::default();
    // SAFETY: `paint` is writable storage and the window is live.
    let screen = unsafe { BeginPaint(window, &mut paint) };
    if screen.is_null() {
        return;
    }
    let mut client = RECT::default();
    // SAFETY: `client` is writable storage and the window belongs to this process.
    unsafe { GetClientRect(window, &mut client) };
    let (width, height) = (client.right, client.bottom);

    // SAFETY: Every object created here is selected out and deleted before the
    // function returns.
    unsafe {
        let buffer = CreateCompatibleDC(screen);
        let bitmap = if buffer.is_null() {
            ptr::null_mut()
        } else {
            CreateCompatibleBitmap(screen, width, height)
        };
        if bitmap.is_null() {
            // No buffer to draw into: a flicker is better than a blank flyout.
            if !buffer.is_null() {
                DeleteDC(buffer);
            }
            draw_flyout(screen, width, height, state);
        } else {
            let previous = SelectObject(buffer, bitmap);
            draw_flyout(buffer, width, height, state);
            BitBlt(screen, 0, 0, width, height, buffer, 0, 0, SRCCOPY);
            SelectObject(buffer, previous);
            DeleteObject(bitmap);
            DeleteDC(buffer);
        }
        EndPaint(window, &paint);
    }
}

fn draw_flyout(device: HDC, width: i32, height: i32, state: &FlyoutState) {
    let theme = FlyoutTheme::current();
    let full = RECT {
        left: 0,
        top: 0,
        right: width,
        bottom: height,
    };
    // SAFETY: The brush is created and deleted here, and the rectangle is a
    // live local for the call.
    unsafe {
        let brush = CreateSolidBrush(theme.background);
        FillRect(device, &full, brush);
        DeleteObject(brush);
        SetBkMode(device, TRANSPARENT as i32);
    }

    let metrics = &state.metrics;
    let left = metrics.padding;
    let right = width - metrics.padding;
    let mut top = metrics.padding;
    for block in flyout_blocks(&state.content) {
        let block_height = block.height(metrics);
        match block {
            FlyoutBlock::Status(text) => draw_line(
                device,
                state.fonts.status,
                theme.text,
                RECT {
                    left,
                    top,
                    right,
                    bottom: top + metrics.status_line,
                },
                text,
            ),
            FlyoutBlock::Message(text) => draw_line(
                device,
                state.fonts.detail,
                theme.dim,
                RECT {
                    left,
                    top,
                    right,
                    bottom: top + metrics.detail_line,
                },
                text,
            ),
            FlyoutBlock::Row(row) => {
                draw_line(
                    device,
                    state.fonts.name,
                    theme.text,
                    RECT {
                        left,
                        top,
                        right,
                        bottom: top + metrics.name_line,
                    },
                    &row.name,
                );
                let bar_top = top + metrics.name_line + metrics.row_gap;
                draw_progress(
                    device,
                    RECT {
                        left,
                        top: bar_top,
                        right,
                        bottom: bar_top + metrics.bar,
                    },
                    row.progress_percent,
                    &theme,
                );
                let detail_top = bar_top + metrics.bar + metrics.row_gap;
                draw_line(
                    device,
                    state.fonts.detail,
                    theme.dim,
                    RECT {
                        left,
                        top: detail_top,
                        right,
                        bottom: detail_top + metrics.detail_line,
                    },
                    &shared::row_detail(row),
                );
            }
        }
        top += block_height + metrics.block_gap;
    }
}

// One line of text, clipped to its rectangle with an ellipsis. Queue titles
// are longer than any flyout, so this is what keeps a release name from
// deciding the layout.
fn draw_line(device: HDC, font: HFONT, color: u32, mut bounds: RECT, text: &str) {
    let text = wide(text);
    // SAFETY: The font belongs to the flyout, the text is nul-terminated and
    // both it and the rectangle outlive the call.
    unsafe {
        let previous = SelectObject(device, font);
        SetTextColor(device, color);
        DrawTextW(
            device,
            text.as_ptr(),
            -1,
            &mut bounds,
            DT_LEFT | DT_SINGLELINE | DT_NOPREFIX | DT_END_ELLIPSIS,
        );
        SelectObject(device, previous);
    }
}

fn draw_progress(device: HDC, bounds: RECT, percent: f64, theme: &FlyoutTheme) {
    let width = bounds.right - bounds.left;
    let filled = if percent.is_finite() {
        ((f64::from(width) * percent.clamp(0.0, 100.0)) / 100.0) as i32
    } else {
        0
    };
    // SAFETY: Each brush is created and deleted here, and each rectangle is a
    // live local for its call.
    unsafe {
        let track = CreateSolidBrush(theme.bar_track);
        FillRect(device, &bounds, track);
        DeleteObject(track);
        if filled > 0 {
            let fill = RECT {
                right: bounds.left + filled.min(width),
                ..bounds
            };
            let brush = CreateSolidBrush(theme.bar_fill);
            FillRect(device, &fill, brush);
            DeleteObject(brush);
        }
    }
}

// ---------------------------------------------------------------------------
// `--webview-smoke`
// ---------------------------------------------------------------------------

// Prove that this binary can start WebView2 and load a real network document,
// on a machine where no Weaver server is installed or running.
//
// This is what catches a WebView2 runtime that is missing, a loader that did
// not link, or a user-data folder the process cannot write.
mod smoke {
    use super::*;

    const WATCHDOG_TIMER_ID: usize = 1;
    const WATCHDOG_INTERVAL_MS: u32 = 1_000;

    pub(super) fn run() -> Result<(), String> {
        super::initialize_com();
        let port = shared::start_smoke_server().unwrap_or_else(|error| fail(&error));
        let url = shared::app_url(port);

        let user_data_folder = std::env::temp_dir().join("weaver-webview-smoke");
        Disk::local()
            .create_dir_all_blocking(&Location::local(user_data_folder.as_path()))
            .unwrap_or_else(|error| {
                fail(&format!(
                    "failed to create the smoke user data folder at {}: {error}",
                    user_data_folder.display()
                ))
            });

        // The smoke test owns its whole thread, so it may create the webview
        // with the pumping helper: there is no other state on this thread for
        // a nested message loop to reenter.
        let window = create_smoke_window();
        let environment = {
            let user_data_folder = wide(&user_data_folder.to_string_lossy());
            let (sender, receiver) = std::sync::mpsc::channel();
            CreateCoreWebView2EnvironmentCompletedHandler::wait_for_async_operation(
                Box::new(move |handler| {
                    // SAFETY: The user data folder string outlives this call.
                    unsafe {
                        CreateCoreWebView2EnvironmentWithOptions(
                            PCWSTR::null(),
                            PCWSTR(user_data_folder.as_ptr()),
                            None::<&ICoreWebView2EnvironmentOptions>,
                            &handler,
                        )
                    }
                    .map_err(webview2_com::Error::WindowsError)
                }),
                Box::new(move |result, environment| {
                    result?;
                    sender
                        .send(environment.ok_or_else(|| windows::core::Error::from(E_POINTER)))
                        .expect("send over mpsc channel");
                    Ok(())
                }),
            )
            .unwrap_or_else(|error| {
                fail(&format!("WebView2 environment creation failed: {error}"))
            });
            receiver
                .recv()
                .unwrap_or_else(|error| {
                    fail(&format!(
                        "WebView2 environment was never delivered: {error}"
                    ))
                })
                .unwrap_or_else(|error| {
                    fail(&format!("WebView2 environment creation failed: {error}"))
                })
        };

        let controller = {
            let (sender, receiver) = std::sync::mpsc::channel();
            CreateCoreWebView2ControllerCompletedHandler::wait_for_async_operation(
                Box::new(move |handler| {
                    // SAFETY: `window` is a live top-level window on this thread.
                    unsafe {
                        environment.CreateCoreWebView2Controller(to_com_hwnd(window), &handler)
                    }
                    .map_err(webview2_com::Error::WindowsError)
                }),
                Box::new(move |result, controller| {
                    result?;
                    sender
                        .send(controller.ok_or_else(|| windows::core::Error::from(E_POINTER)))
                        .expect("send over mpsc channel");
                    Ok(())
                }),
            )
            .unwrap_or_else(|error| fail(&format!("WebView2 controller creation failed: {error}")));
            receiver
                .recv()
                .unwrap_or_else(|error| {
                    fail(&format!("WebView2 controller was never delivered: {error}"))
                })
                .unwrap_or_else(|error| {
                    fail(&format!("WebView2 controller creation failed: {error}"))
                })
        };

        // SAFETY: The controller was just created for this window.
        let webview = unsafe { controller.CoreWebView2() }
            .unwrap_or_else(|error| fail(&format!("WebView2 was not available: {error}")));

        let handler = NavigationCompletedEventHandler::create(Box::new(|_webview, arguments| {
            let Some(arguments) = arguments else {
                fail("WebView2 reported a navigation with no result");
            };
            // SAFETY: Both values are read out of the event arguments while
            // the event is being delivered.
            let (succeeded, status) = unsafe {
                let mut succeeded = windows::core::BOOL(0);
                arguments.IsSuccess(&mut succeeded)?;
                let mut status = Default::default();
                arguments.WebErrorStatus(&mut status)?;
                (succeeded.as_bool(), status)
            };
            if succeeded {
                report_success();
                std::process::exit(0);
            }
            fail(&format!(
                "WebView2 could not load the test page: web error status {}",
                status.0
            ));
        }));

        // SAFETY: The webview outlives the handler it reference counts, and
        // the navigation target is a loopback URL this process is serving.
        unsafe {
            let mut token = 0;
            webview
                .add_NavigationCompleted(&handler, &mut token)
                .unwrap_or_else(|error| {
                    fail(&format!("WebView2 event registration failed: {error}"))
                });
            webview
                .Navigate(&windows::core::HSTRING::from(&url))
                .unwrap_or_else(|error| fail(&format!("WebView2 navigation failed: {error}")));
        }

        // SAFETY: The window is live and the timer id is private to it.
        unsafe { SetTimer(window, WATCHDOG_TIMER_ID, WATCHDOG_INTERVAL_MS, None) };

        let deadline = Instant::now() + SMOKE_TIMEOUT;
        let mut message = MSG::default();
        loop {
            // SAFETY: `message` is valid writable storage for the call.
            let result = unsafe { GetMessageW(&mut message, ptr::null_mut(), 0, 0) };
            if result <= 0 {
                fail("the smoke test event loop ended before the page loaded");
            }
            if message.message == WM_TIMER && Instant::now() >= deadline {
                // SAFETY: The timer was set on this window above.
                unsafe { KillTimer(window, WATCHDOG_TIMER_ID) };
                fail("timed out waiting for WebView2 to load the test page");
            }
            // SAFETY: The message was populated by GetMessageW.
            unsafe {
                TranslateMessage(&message);
                DispatchMessageW(&message);
            }
        }
    }

    // A real top-level window that is never shown. WebView2 needs a window to
    // parent its browser to; it does not need anyone to see it, which is what
    // makes this runnable on a build machine.
    fn create_smoke_window() -> HWND {
        let class_name = wide("ScryerMedia.Weaver.Desktop.v1.SmokeWindow");
        let window_class = WNDCLASSW {
            lpfnWndProc: Some(DefWindowProcW),
            lpszClassName: class_name.as_ptr(),
            ..Default::default()
        };
        // SAFETY: The class name and callback remain valid for process lifetime.
        if unsafe { RegisterClassW(&window_class) } == 0 {
            fail(&format!(
                "failed to register the smoke window class: {}",
                std::io::Error::last_os_error()
            ));
        }
        let title = wide("Weaver webview smoke");
        // SAFETY: The class is registered and both strings outlive the call.
        let window = unsafe {
            CreateWindowExW(
                0,
                class_name.as_ptr(),
                title.as_ptr(),
                WS_OVERLAPPEDWINDOW,
                0,
                0,
                800,
                600,
                ptr::null_mut(),
                ptr::null_mut(),
                GetModuleHandleW(ptr::null()),
                ptr::null(),
            )
        };
        if window.is_null() {
            fail(&format!(
                "failed to create the smoke window: {}",
                std::io::Error::last_os_error()
            ));
        }
        window
    }

    // Report a smoke failure and stop. The exit code is what CI reads; the
    // message is what a human reads when CI goes red.
    //
    // Both of these write through `writeln!` rather than `println!` because
    // `weaver-tray.exe` is a GUI-subsystem binary: it only has usable
    // standard handles when the process that started it supplied them, and a
    // panicking print would replace the real result with a confusing one.
    fn fail(reason: &str) -> ! {
        use std::io::Write;

        let mut stderr = std::io::stderr();
        let _ = writeln!(stderr, "webview-smoke: {reason}");
        let _ = stderr.flush();
        std::process::exit(1);
    }

    fn report_success() {
        use std::io::Write;

        let mut stdout = std::io::stdout();
        let _ = writeln!(stdout, "{SMOKE_SUCCESS_LINE}");
        let _ = stdout.flush();
    }
}

fn append_menu(menu: HMENU, id: u32, label: &str, flags: u32) -> Result<(), String> {
    let label = wide(label);
    // SAFETY: The menu is owned by the caller and the UTF-16 label remains live for the call.
    if unsafe { AppendMenuW(menu, flags, id as usize, label.as_ptr()) } == 0 {
        return Err(format!(
            "failed to add Weaver tray menu item: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

fn open_target(target: &str) -> Result<(), String> {
    let verb = wide("open");
    let target = wide(target);
    // SAFETY: Both strings are nul-terminated and remain live through the shell call.
    let result = unsafe {
        ShellExecuteW(
            ptr::null_mut(),
            verb.as_ptr(),
            target.as_ptr(),
            ptr::null(),
            ptr::null(),
            SW_SHOWNORMAL,
        )
    } as isize;
    if result <= 32 {
        return Err(format!(
            "Windows could not open {target:?}; ShellExecute error {result}"
        ));
    }
    Ok(())
}

// Ask whether to open what holds the port. Anything but OK is no.
fn confirm_foreign_listener(port: u16) -> bool {
    use windows_sys::Win32::UI::WindowsAndMessaging::{IDOK, MB_ICONWARNING, MB_OKCANCEL};
    let title = wide("Weaver");
    let message = wide(&format!(
        "{}\r\n\r\nChoose OK to open it, or Cancel to quit.",
        shared::foreign_listener_question(port)
    ));
    // SAFETY: Both nul-terminated buffers remain live until the dialog closes.
    let choice = unsafe {
        MessageBoxW(
            ptr::null_mut(),
            message.as_ptr(),
            title.as_ptr(),
            MB_ICONWARNING | MB_OKCANCEL,
        )
    };
    choice == IDOK
}

fn show_setup_code(code: &str) {
    use std::io::Write;
    use std::os::windows::process::CommandExt;
    use std::process::{Command, Stdio};
    use windows_sys::Win32::UI::WindowsAndMessaging::{IDOK, MB_ICONINFORMATION, MB_OKCANCEL};
    let title = wide("Finish Weaver setup");
    let message = wide(&format!(
        "Enter this one-time setup code in the browser wizard:\r\n\r\n{code}\r\n\r\nChoose OK to copy the code to the clipboard."
    ));
    // SAFETY: Both nul-terminated buffers remain live until the dialog closes.
    let choice = unsafe {
        MessageBoxW(
            ptr::null_mut(),
            message.as_ptr(),
            title.as_ptr(),
            MB_ICONINFORMATION | MB_OKCANCEL,
        )
    };
    if choice != IDOK {
        return;
    }
    let copied = (|| -> std::io::Result<()> {
        let root = std::env::var_os("SystemRoot")
            .ok_or_else(|| std::io::Error::other("SystemRoot is unavailable"))?;
        let mut child = Command::new(Path::new(&root).join("System32").join("clip.exe"))
            .creation_flags(0x08000000)
            .stdin(Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(code.as_bytes())?;
        }
        if !child.wait()?.success() {
            return Err(std::io::Error::other("clipboard copy failed"));
        }
        Ok(())
    })();
    if copied.is_err() {
        show_error(
            "Clipboard unavailable",
            "The code could not be copied. Restart Weaver to display a new setup code.",
        );
    }
}

pub(super) fn show_error(title: &str, message: &str) {
    let title = wide(title);
    let message = wide(message);
    // SAFETY: The message buffers are nul-terminated and remain live through the dialog call.
    unsafe {
        MessageBoxW(
            ptr::null_mut(),
            message.as_ptr(),
            title.as_ptr(),
            MB_ICONERROR | MB_OK,
        );
    }
}

fn wide(value: &str) -> Vec<u16> {
    std::ffi::OsStr::new(value)
        .encode_wide()
        .chain(Some(0))
        .collect()
}

fn write_wide_buffer(buffer: &mut [u16], value: &str) {
    let encoded = std::ffi::OsStr::new(value).encode_wide();
    for (slot, value) in buffer.iter_mut().zip(encoded) {
        *slot = value;
    }
}

#[cfg(test)]
mod tests {
    use windows_sys::Win32::UI::Shell::{NIN_POPUPCLOSE, NIN_POPUPOPEN, NIN_SELECT};
    use windows_sys::Win32::UI::WindowsAndMessaging::{WM_CONTEXTMENU, WM_LBUTTONUP, WM_RBUTTONUP};

    use super::{
        APP_WINDOW_CLASS, FLYOUT_CLOSE_TIMER, FLYOUT_POLL_TIMER, FLYOUT_WINDOW_CLASS,
        HIDE_WINDOW_VIRTUAL_KEY, LaunchMode, MENU_EXIT, MENU_OPEN, MENU_OPEN_BROWSER,
        MENU_OPEN_LOGS, MENU_RESTART, MENU_START, MENU_STOP, MENU_TOGGLE_STARTUP, NIN_KEYSELECT,
        OpenTarget, POINT, callback_anchor, launch_mode, tray_mutex_name_for_user,
    };

    fn mode(arguments: &[&str]) -> Result<LaunchMode, String> {
        launch_mode(arguments.iter().map(std::ffi::OsString::from))
    }

    #[test]
    fn open_takes_one_file_or_magnet_link() {
        assert!(matches!(
            mode(&["--open", r"C:\Downloads\Show.nzb"]),
            Ok(LaunchMode::Open(OpenTarget::File(_)))
        ));
        assert!(matches!(
            mode(&["--open", r"C:\Downloads\Show.torrent"]),
            Ok(LaunchMode::Open(OpenTarget::File(_)))
        ));
        assert!(matches!(
            mode(&["--open", "magnet:?xt=urn:btih:abc"]),
            Ok(LaunchMode::Open(OpenTarget::Magnet(_)))
        ));
        assert!(mode(&["--open"]).is_err());
        assert!(mode(&["--open", r"C:\Downloads\setup.exe"]).is_err());
        assert!(mode(&["--open", r"C:\a.nzb", r"C:\b.nzb"]).is_err());
        // A link is never echoed back, with or without `--open`.
        let error = mode(&["magnet:?xt=urn:btih:abc&tr=passkey"]).unwrap_err();
        assert!(!error.contains("passkey"), "{error}");
        assert!(matches!(mode(&[]), Ok(LaunchMode::Interactive)));
        assert!(matches!(mode(&["--version"]), Ok(LaunchMode::PrintVersion)));
    }

    #[test]
    fn every_stop_by_name_asks_for_as_long_as_the_tray_gives_its_own_server() {
        use super::{
            EXIT_STOP_POLICY, SESSION_END_EXIT_STOP_POLICY, SESSION_END_STOP_TIMEOUT,
            SHUTDOWN_STOP_POLICY, SHUTDOWN_TRAY_EXIT_WAIT, shared::GRACEFUL_STOP_TIMEOUT,
        };

        for policy in [EXIT_STOP_POLICY, SHUTDOWN_STOP_POLICY] {
            assert_eq!(
                policy.ask_interval * policy.ask_attempts,
                GRACEFUL_STOP_TIMEOUT
            );
        }
        // `--shutdown` outwaits a tray that stops a server it started and
        // then one it adopted.
        assert!(SHUTDOWN_TRAY_EXIT_WAIT > GRACEFUL_STOP_TIMEOUT + EXIT_STOP_POLICY.budget());
        // The end of a session stays inside the limit Windows puts on it.
        assert!(SESSION_END_EXIT_STOP_POLICY.budget() <= SESSION_END_STOP_TIMEOUT);
    }

    #[test]
    fn tray_mutex_is_global_but_scoped_to_one_windows_user() {
        assert_eq!(
            tray_mutex_name_for_user("EXAMPLE-PC", "example"),
            "Global\\ScryerMedia.Weaver.Desktop.v1.Tray.004500580041004D0050004C0045002D00500043005C006500780061006D0070006C0065"
        );
    }

    #[test]
    fn every_menu_command_has_its_own_id() {
        let commands = [
            MENU_OPEN,
            MENU_OPEN_BROWSER,
            MENU_START,
            MENU_STOP,
            MENU_RESTART,
            MENU_OPEN_LOGS,
            MENU_TOGGLE_STARTUP,
            MENU_EXIT,
        ];
        let mut seen = commands.to_vec();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), commands.len(), "duplicate tray menu command id");
        // Zero is what TrackPopupMenu returns when the user dismisses the
        // menu, so no command may use it.
        assert!(!commands.contains(&0));
    }

    #[test]
    fn the_app_window_class_is_not_the_tray_class() {
        assert_ne!(APP_WINDOW_CLASS, super::CLASS_NAME);
        assert_ne!(FLYOUT_WINDOW_CLASS, super::CLASS_NAME);
        assert_ne!(FLYOUT_WINDOW_CLASS, APP_WINDOW_CLASS);
    }

    // Every notification-icon event the tray answers has to reach a different
    // arm. `NIN_KEYSELECT` is spelled out here rather than imported because
    // windows-sys does not name it.
    #[test]
    fn every_tray_callback_event_is_distinct() {
        let events = [
            WM_LBUTTONUP,
            WM_RBUTTONUP,
            WM_CONTEXTMENU,
            NIN_SELECT,
            NIN_KEYSELECT,
            NIN_POPUPOPEN,
            NIN_POPUPCLOSE,
        ];
        let mut seen = events.to_vec();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), events.len(), "duplicate tray callback event");
        assert_eq!(NIN_KEYSELECT, NIN_SELECT + 1);
    }

    #[test]
    fn the_flyout_timers_do_not_collide() {
        assert_ne!(FLYOUT_POLL_TIMER, FLYOUT_CLOSE_TIMER);
        // The smoke watchdog's id, on a window neither timer is set on.
        assert_ne!(FLYOUT_POLL_TIMER, 1);
        assert_ne!(FLYOUT_CLOSE_TIMER, 1);
    }

    // Version 4 packs the anchor into `wparam` as two signed 16-bit
    // coordinates: a monitor left of or above the primary one has negative
    // ones, and reading them unsigned would put the flyout off the desktop.
    #[test]
    fn the_callback_anchor_is_signed() {
        let packed = ((-40i16 as u16 as usize) << 16) | (-1200i16 as u16 as usize);
        let POINT { x, y } = callback_anchor(packed);
        assert_eq!((x, y), (-1200, -40));
    }

    #[test]
    fn ctrl_w_is_the_letter_w() {
        assert_eq!(HIDE_WINDOW_VIRTUAL_KEY, 0x57);
    }
}
