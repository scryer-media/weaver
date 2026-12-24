// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The C calls the iOS app runs the server with, inside its own process:
//
//   typedef void (*weaver_host_message_fn)(void *context, const uint8_t *json, size_t len);
//   int32_t weaver_host_run(const char *config_path, uint16_t port,
//                           weaver_host_message_fn on_message, void *context);
//   void weaver_host_send(const uint8_t *json, size_t len);
//   void weaver_host_stop(void);
//
// The messages both ways are `android_host`'s, one JSON object each.

use std::ffi::{CStr, OsString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::android_host;

type HostMessageFn = unsafe extern "C" fn(context: *mut c_void, json: *const u8, len: usize);

// The stack a program's main thread has on macOS, where the server's start
// otherwise runs. A thread's own default is smaller.
const SERVER_STACK_BYTES: usize = 8 * 1024 * 1024;

// How a run ended, as `weaver_host_run` returns it. Zero is a clean stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
enum RunEnd {
    Stopped = 0,
    // No configuration path or no callback, or a path that is not UTF-8.
    BadArgument = 1,
    // This process runs the server, or has run it.
    AlreadyRun = 2,
    // The operating system gave no thread, or no runtime.
    NotStarted = 3,
    // The server's thread panicked.
    Panicked = 4,
}

// A process runs the server once: its logger, thread pool and host channel
// are set for the life of the process.
static RUN: AtomicBool = AtomicBool::new(false);

// The app's callback and the pointer it is given back.
struct AppTarget {
    on_message: HostMessageFn,
    context: *mut c_void,
}

// SAFETY: the pointer is only ever passed back to the app, never read here,
// and the app agrees in `weaver_host_run` to be called from another thread.
#[allow(unsafe_code)]
unsafe impl Send for AppTarget {}

impl AppTarget {
    fn call(&self, json: &[u8]) {
        // SAFETY: the app gave this function and context to `weaver_host_run`
        // for calls until that returns, and `run` releases the callback
        // before it does. `json` is live for the whole call.
        #[allow(unsafe_code)]
        unsafe {
            (self.on_message)(self.context, json.as_ptr(), json.len());
        }
    }
}

fn run(config_path: String, port: u16, app: AppTarget) -> RunEnd {
    if RUN.swap(true, Ordering::SeqCst) {
        return RunEnd::AlreadyRun;
    }
    android_host::register_app(Box::new(move |json| app.call(json)));
    let port = port.to_string();
    let args = ["weaver", "--config", &config_path, "serve", "--port", &port].map(OsString::from);
    let end = match std::thread::Builder::new()
        .name("weaver-server".into())
        .stack_size(SERVER_STACK_BYTES)
        .spawn(move || crate::run_command(args))
    {
        Ok(server) => match server.join() {
            Ok(Ok(())) => RunEnd::Stopped,
            Ok(Err(_)) => RunEnd::NotStarted,
            Err(_) => RunEnd::Panicked,
        },
        Err(_) => {
            // Nothing ran, so the app may try again.
            RUN.store(false, Ordering::SeqCst);
            RunEnd::NotStarted
        }
    };
    android_host::release_app();
    end
}

// Runs the server on the configuration at `config_path` and returns once it
// has stopped: zero for a clean stop. Port zero takes any free one; the
// `ready` message names it. `on_message` is called from a server
// thread, never after this returns.
//
// SAFETY: `config_path` is null or a NUL-terminated string that lives until
// this returns. `on_message` is null or a function that may be called with
// `context` from any thread until this returns.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weaver_host_run(
    config_path: *const c_char,
    port: u16,
    on_message: Option<HostMessageFn>,
    context: *mut c_void,
) -> i32 {
    let Some(on_message) = on_message else {
        return RunEnd::BadArgument as i32;
    };
    if config_path.is_null() {
        return RunEnd::BadArgument as i32;
    }
    // SAFETY: not null, and NUL-terminated and live by this call's contract.
    let config_path = unsafe { CStr::from_ptr(config_path) };
    let Ok(config_path) = config_path.to_str() else {
        return RunEnd::BadArgument as i32;
    };
    let app = AppTarget {
        on_message,
        context,
    };
    catch_unwind(AssertUnwindSafe(|| run(config_path.to_owned(), port, app)))
        .unwrap_or(RunEnd::Panicked) as i32
}

// Takes one JSON line from the app. One longer than the channel's bound is
// dropped.
//
// SAFETY: `json` is null or points to `len` readable bytes that do not change
// until this returns.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weaver_host_send(json: *const u8, len: usize) {
    if json.is_null() || len > isize::MAX as usize {
        return;
    }
    // SAFETY: not null, no longer than a slice may be, and readable and
    // unchanging for `len` bytes by this call's contract.
    let line = unsafe { std::slice::from_raw_parts(json, len) };
    // A panic has nothing to return through; it must only not cross into C.
    let _ = catch_unwind(AssertUnwindSafe(|| android_host::deliver_app_line(line)));
}

// Asks the server to stop. `weaver_host_run` returns once it has. A stop
// asked for while the server is still starting is kept until it has started.
//
// SAFETY: takes nothing from the caller; the symbol name is this crate's own.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn weaver_host_stop() {
    let _ = catch_unwind(android_host::close_host);
}
