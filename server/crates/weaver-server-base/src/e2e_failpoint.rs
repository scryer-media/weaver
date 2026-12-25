// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

pub const STATUS_ENTER_PAUSED: &str = "status.enter_paused";
pub const STATUS_ENTER_VERIFYING: &str = "status.enter_verifying";
pub const STATUS_ENTER_REPAIRING: &str = "status.enter_repairing";
pub const STATUS_ENTER_QUEUED_REPAIR: &str = "status.enter_queued_repair";
pub const STATUS_ENTER_QUEUED_EXTRACT: &str = "status.enter_queued_extract";
// A graph job is extracting: an engine run, on its blocking thread, still
// producing members once every volume it reads is in. Held there, it stops
// that one run and nothing else.
pub const STATUS_ENTER_EXTRACTING: &str = "status.enter_extracting";

// An engine run over an object's volumes, on its blocking thread, as it
// finds each member.
pub const EXTRACT_MEMBER_START: &str = "extract.member_start";
// A member's file has moved to the name a committed checkpoint recorded for
// it, and the checkpoint that says it moved has not yet been written.
pub const EXTRACT_AFTER_RENAME_BEFORE_RECORD: &str = "extract.after_rename_before_record";
// A recovery set's repair, on its blocking thread, before it reads anything.
pub const REPAIR_TASK_START: &str = "repair.task_start";

// After a recovery set's repair has ruled and before the job's delivery
// moves anything, off the pipeline's loop, so a held job stands still while the
// queue keeps moving.
pub const DIRECT_STORE_POST_REPAIR_VERIFY: &str = "direct_store.post_repair_verify";

struct ConfiguredFailpoint {
    name: String,
    fired: AtomicBool,
}

struct ConfiguredDelay {
    name: String,
    millis: u64,
    fired: AtomicBool,
}

struct ConfiguredShutdownHold {
    name: String,
    fired: AtomicBool,
}

// Whether the scheduler has been told to shut down, for a hook held until
// then. Set by [`release_shutdown_holds`], never cleared: a process that has
// been told to stop is not told to carry on.
static SHUTDOWN_SIGNALLED: std::sync::Mutex<bool> = std::sync::Mutex::new(false);
static SHUTDOWN_WAKE: std::sync::Condvar = std::sync::Condvar::new();

fn configured_failpoint() -> &'static Option<ConfiguredFailpoint> {
    static FAILPOINT: OnceLock<Option<ConfiguredFailpoint>> = OnceLock::new();
    FAILPOINT.get_or_init(|| {
        std::env::var("WEAVER_E2E_FAILPOINT")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(|name| ConfiguredFailpoint {
                name,
                fired: AtomicBool::new(false),
            })
    })
}

fn configured_delay() -> &'static Option<ConfiguredDelay> {
    static DELAY: OnceLock<Option<ConfiguredDelay>> = OnceLock::new();
    DELAY.get_or_init(|| {
        let raw = std::env::var("WEAVER_E2E_DELAY").ok()?;
        let raw = raw.trim();
        if raw.is_empty() {
            return None;
        }
        let (name, millis) = raw.rsplit_once('=')?;
        let millis = millis.trim().parse::<u64>().ok()?;
        if millis == 0 {
            return None;
        }
        Some(ConfiguredDelay {
            name: name.trim().to_string(),
            millis,
            fired: AtomicBool::new(false),
        })
    })
}

fn configured_shutdown_hold() -> &'static Option<ConfiguredShutdownHold> {
    static HOLD: OnceLock<Option<ConfiguredShutdownHold>> = OnceLock::new();
    HOLD.get_or_init(|| {
        std::env::var("WEAVER_E2E_HOLD")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(|name| ConfiguredShutdownHold {
                name,
                fired: AtomicBool::new(false),
            })
    })
}

// Releases every hook held by `WEAVER_E2E_HOLD`, and lets any hook reached
// afterwards through at once. Called when the scheduler is told to shut down.
pub fn release_shutdown_holds() {
    *SHUTDOWN_SIGNALLED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
    SHUTDOWN_WAKE.notify_all();
}

// The first caller to reach `name`, when `WEAVER_E2E_HOLD` names it, parks
// there until the scheduler is told to shut down.
fn maybe_hold_until_shutdown(name: &str) {
    let Some(configured) = configured_shutdown_hold().as_ref() else {
        return;
    };
    if configured.name != name {
        return;
    }
    if configured
        .fired
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }

    tracing::warn!(hook = name, "holding e2e delay hook until shutdown");
    off_the_runtime(|| {
        let mut signalled = SHUTDOWN_SIGNALLED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*signalled {
            signalled = SHUTDOWN_WAKE
                .wait(signalled)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    });
    tracing::warn!(hook = name, "releasing e2e delay hook for shutdown");
}

// Runs a wait that blocks its thread. A hook can sit on a runtime worker, the
// pipeline's loop among them, and a worker blocked outright strands the task
// it woke last, which no other worker can take: the database writer, say,
// which the shutdown that would end the hold then waits on. So the worker
// gives its tasks to another thread first.
fn off_the_runtime<T>(wait: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    }
}

// A named delay hook: sleeps once for `WEAVER_E2E_DELAY=<name>=<millis>`, or
// holds once for `WEAVER_E2E_HOLD=<name>` until the process is told to shut
// down.
pub fn maybe_delay(name: &str) {
    maybe_hold_until_shutdown(name);
    let Some(configured) = configured_delay().as_ref() else {
        return;
    };
    if configured.name != name {
        return;
    }
    if configured
        .fired
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }

    tracing::warn!(
        delay_ms = configured.millis,
        hook = name,
        "tripping e2e delay hook"
    );
    off_the_runtime(|| std::thread::sleep(std::time::Duration::from_millis(configured.millis)));
}

// Whether a delay, a hold or a failpoint names `name` and has yet to fire,
// for a hook whose own condition costs something to read.
pub fn armed(name: &str) -> bool {
    let unfired =
        |configured: &str, fired: &AtomicBool| configured == name && !fired.load(Ordering::SeqCst);
    configured_delay()
        .as_ref()
        .is_some_and(|configured| unfired(&configured.name, &configured.fired))
        || configured_shutdown_hold()
            .as_ref()
            .is_some_and(|configured| unfired(&configured.name, &configured.fired))
        || configured_failpoint()
            .as_ref()
            .is_some_and(|configured| unfired(&configured.name, &configured.fired))
}

// The delay or hold, then the failpoint, that `name` names.
pub fn fire(name: &str) {
    maybe_delay(name);
    maybe_trip(name);
}

pub fn maybe_trip(name: &str) {
    let Some(configured) = configured_failpoint().as_ref() else {
        return;
    };
    if configured.name != name {
        return;
    }
    if configured
        .fired
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }

    tracing::warn!(failpoint = name, "tripping e2e failpoint");
    // The log's delivery thread may not write the line above, or the ones
    // before it, before the abort. Standard error is written here, so the
    // harness always finds the trip.
    eprintln!(
        "{}",
        weaver_json::json!({
            "level": "WARN",
            "target": "weaver_server_core::e2e_failpoint",
            "fields": { "message": "tripping e2e failpoint", "failpoint": name },
        })
    );
    std::process::abort();
}

// A rename crash can select exact destinations after `@`, separated by `|`.
// Unrelated recovery-volume moves must not consume a payload crash hook.
pub fn fire_rename(destination: &str) {
    if let Some(configured) = configured_failpoint().as_ref()
        && rename_target_matches(&configured.name, destination)
    {
        fire(&configured.name);
    }
    fire(EXTRACT_AFTER_RENAME_BEFORE_RECORD);
}

fn rename_target_matches(configured: &str, destination: &str) -> bool {
    configured
        .strip_prefix(EXTRACT_AFTER_RENAME_BEFORE_RECORD)
        .and_then(|suffix| suffix.strip_prefix('@'))
        .is_some_and(|targets| targets.split('|').any(|target| target == destination))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rename_crash_selects_only_the_requested_payloads() {
        let configured =
            format!("{EXTRACT_AFTER_RENAME_BEFORE_RECORD}@lantern.bin|beacon.bin|beacon (1).bin");
        for name in ["lantern.bin", "beacon.bin", "beacon (1).bin"] {
            assert!(rename_target_matches(&configured, name));
        }
        for name in ["set.vol0+4.par3", "00-keep.bin", "lantern.bin.par3"] {
            assert!(!rename_target_matches(&configured, name));
        }
        assert!(!rename_target_matches(
            EXTRACT_AFTER_RENAME_BEFORE_RECORD,
            "lantern.bin"
        ));
    }

    // A task spawned from a worker goes to that worker's own slot, which no
    // other worker takes from. The wait ends only when that task runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_on_a_worker_strands_no_task_of_that_worker() {
        let holder = tokio::spawn(async {
            let (ran, wait) = std::sync::mpsc::channel::<()>();
            tokio::spawn(async move {
                ran.send(()).expect("the holder waits");
            });
            off_the_runtime(|| wait.recv()).expect("the spawned task ran");
        });
        holder.await.expect("holder");
    }
}
