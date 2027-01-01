// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;
#[cfg(unix)]
use std::mem::MaybeUninit;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::sql_engine::SqlEngine;

const ENABLE_ENV: &str = "WEAVER_PROFILE_HOT_PATHS";
const INTERVAL_ENV: &str = "WEAVER_PROFILE_HOT_PATHS_INTERVAL_SECS";
const TOP_N_ENV: &str = "WEAVER_PROFILE_HOT_PATHS_TOP_N";

#[derive(Clone, Default)]
struct Bucket {
    count: u64,
    total_ns: u128,
    max_ns: u128,
}

struct Profiler {
    started: Instant,
    started_cpu: Option<CpuUsage>,
    last_emit: Mutex<Instant>,
    buckets: Mutex<BTreeMap<String, Bucket>>,
    cpu_buckets: Mutex<BTreeMap<String, Bucket>>,
    value_buckets: Mutex<BTreeMap<String, Bucket>>,
    interval: Duration,
    top_n: usize,
}

pub fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var(ENABLE_ENV)
            .ok()
            .map(|value| {
                let normalized = value.trim().to_ascii_lowercase();
                !(normalized.is_empty()
                    || normalized == "0"
                    || normalized == "false"
                    || normalized == "off")
            })
            .unwrap_or(false)
    })
}

pub fn record(label: &'static str, elapsed: Duration) {
    if !enabled() {
        return;
    }
    profiler().record(label.to_string(), elapsed);
}

pub fn record_owned(label: String, elapsed: Duration) {
    if !enabled() {
        return;
    }
    profiler().record(label, elapsed);
}

pub fn record_cpu_sample(label: &'static str, elapsed: Duration) {
    if !enabled() {
        return;
    }
    profiler().record_cpu(label.to_string(), elapsed);
}

pub fn record_value(label: &'static str, value: u64) {
    if !enabled() {
        return;
    }
    profiler().record_value(label.to_string(), value);
}

pub fn record_value_owned(label: String, value: u64) {
    if !enabled() {
        return;
    }
    profiler().record_value(label, value);
}

// A scope reads the clock only while profiling is on: with it off a scope is
// its label and nothing else, so a per-article scope costs no clock read.
pub fn scope(label: &'static str) -> Scope {
    Scope {
        label,
        started: probe_started(),
    }
}

// [`scope`] for a label only known at runtime (per-command / per-caller
// buckets). The `String` is built by the caller either way, so this stays out
// of the disabled fast path by never being reached when profiling is off —
// callers guard with [`enabled`] or accept one allocation.
pub fn owned_scope(label: String) -> OwnedScope {
    OwnedScope {
        label,
        started: probe_started(),
    }
}

fn probe_started() -> Option<Instant> {
    enabled().then(|| {
        #[cfg(test)]
        SCOPE_CLOCK_READS.with(|reads| reads.set(reads.get() + 1));
        Instant::now()
    })
}

#[cfg(test)]
thread_local! {
    static SCOPE_CLOCK_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// Clock reads this thread's scopes have taken on opening.
#[cfg(test)]
pub(crate) fn scope_clock_reads() -> u64 {
    SCOPE_CLOCK_READS.with(std::cell::Cell::get)
}

pub fn cpu_scope(label: &'static str) -> CpuScope {
    let enabled = enabled();
    CpuScope {
        label,
        started: enabled.then(thread_cpu_time).flatten(),
        enabled,
    }
}

pub fn record_sql_op(engine: SqlEngine, op_name: &'static str, elapsed: Duration) {
    if !enabled() {
        return;
    }
    profiler().record(format!("sql.tx.{engine}.{op_name}"), elapsed);
}

pub fn record_sql_statement(
    engine: SqlEngine,
    action: &'static str,
    template: &str,
    elapsed: Duration,
) {
    if !enabled() {
        return;
    }
    let detail = classify_sql(template);
    profiler().record(format!("sql.{engine}.{action}.{detail}"), elapsed);
}

pub struct Scope {
    label: &'static str,
    started: Option<Instant>,
}

impl Drop for Scope {
    fn drop(&mut self) {
        if let Some(started) = self.started {
            profiler().record(self.label.to_string(), started.elapsed());
        }
    }
}

pub struct OwnedScope {
    label: String,
    started: Option<Instant>,
}

impl Drop for OwnedScope {
    fn drop(&mut self) {
        if let Some(started) = self.started {
            profiler().record(std::mem::take(&mut self.label), started.elapsed());
        }
    }
}

pub struct CpuScope {
    label: &'static str,
    started: Option<Duration>,
    enabled: bool,
}

impl Drop for CpuScope {
    fn drop(&mut self) {
        if !self.enabled {
            return;
        }
        let Some(started) = self.started else {
            return;
        };
        let Some(current) = thread_cpu_time() else {
            return;
        };
        profiler().record_cpu(self.label.to_string(), current.saturating_sub(started));
    }
}

fn profiler() -> &'static Profiler {
    static PROFILER: OnceLock<Profiler> = OnceLock::new();
    PROFILER.get_or_init(|| {
        let interval = std::env::var(INTERVAL_ENV)
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|seconds| *seconds > 0)
            .map(Duration::from_secs)
            .unwrap_or_else(|| Duration::from_secs(10));
        let top_n = std::env::var(TOP_N_ENV)
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|count| *count > 0)
            .unwrap_or(32);
        let now = Instant::now();
        Profiler {
            started: now,
            started_cpu: process_cpu_usage(),
            last_emit: Mutex::new(now),
            buckets: Mutex::new(BTreeMap::new()),
            cpu_buckets: Mutex::new(BTreeMap::new()),
            value_buckets: Mutex::new(BTreeMap::new()),
            interval,
            top_n,
        }
    })
}

impl Profiler {
    fn record(&self, label: String, elapsed: Duration) {
        {
            let mut buckets = self.buckets.lock().expect("perf probe buckets poisoned");
            let bucket = buckets.entry(label).or_default();
            let elapsed_ns = elapsed.as_nanos();
            bucket.count = bucket.count.saturating_add(1);
            bucket.total_ns = bucket.total_ns.saturating_add(elapsed_ns);
            bucket.max_ns = bucket.max_ns.max(elapsed_ns);
        }
        self.emit_if_due();
    }

    fn record_cpu(&self, label: String, elapsed: Duration) {
        {
            let mut buckets = self
                .cpu_buckets
                .lock()
                .expect("perf probe cpu buckets poisoned");
            let bucket = buckets.entry(label).or_default();
            let elapsed_ns = elapsed.as_nanos();
            bucket.count = bucket.count.saturating_add(1);
            bucket.total_ns = bucket.total_ns.saturating_add(elapsed_ns);
            bucket.max_ns = bucket.max_ns.max(elapsed_ns);
        }
        self.emit_if_due();
    }

    fn record_value(&self, label: String, value: u64) {
        {
            let mut buckets = self
                .value_buckets
                .lock()
                .expect("perf probe value buckets poisoned");
            let bucket = buckets.entry(label).or_default();
            let value = u128::from(value);
            bucket.count = bucket.count.saturating_add(1);
            bucket.total_ns = bucket.total_ns.saturating_add(value);
            bucket.max_ns = bucket.max_ns.max(value);
        }
        self.emit_if_due();
    }

    fn emit_if_due(&self) {
        let now = Instant::now();
        {
            let mut last_emit = self.last_emit.lock().expect("perf probe timer poisoned");
            if now.duration_since(*last_emit) < self.interval {
                return;
            }
            *last_emit = now;
        }

        let mut rows = {
            let buckets = self.buckets.lock().expect("perf probe buckets poisoned");
            buckets
                .iter()
                .map(|(label, bucket)| (label.clone(), bucket.clone()))
                .collect::<Vec<_>>()
        };
        rows.sort_by(|(_, left), (_, right)| {
            right
                .total_ns
                .cmp(&left.total_ns)
                .then_with(|| right.max_ns.cmp(&left.max_ns))
        });

        let wall = now.duration_since(self.started);
        if let Some(cpu) = self
            .started_cpu
            .and_then(|started| process_cpu_usage().map(|current| current.saturating_sub(started)))
        {
            let cpu_total = cpu.total();
            tracing::info!(
                target: "weaver::perf_probe",
                elapsed_secs = wall.as_secs(),
                bucket_count = rows.len(),
                top_n = self.top_n,
                cpu_sample_available = true,
                cpu_user_ms = duration_ms(cpu.user),
                cpu_system_ms = duration_ms(cpu.system),
                cpu_total_ms = duration_ms(cpu_total),
                cpu_util_pct = cpu_util_pct(cpu_total, wall),
                "weaver hot-path profile summary"
            );
        } else {
            tracing::info!(
                target: "weaver::perf_probe",
                elapsed_secs = wall.as_secs(),
                bucket_count = rows.len(),
                top_n = self.top_n,
                cpu_sample_available = false,
                "weaver hot-path profile summary"
            );
        }
        for (label, bucket) in rows.into_iter().take(self.top_n) {
            let avg_ns = if bucket.count == 0 {
                0
            } else {
                bucket.total_ns / u128::from(bucket.count)
            };
            tracing::info!(
                target: "weaver::perf_probe",
                bucket = %label,
                count = bucket.count,
                total_ms = ns_to_ms(bucket.total_ns),
                avg_us = ns_to_us(avg_ns),
                max_ms = ns_to_ms(bucket.max_ns),
                "weaver hot-path profile bucket"
            );
        }

        let mut cpu_rows = {
            let buckets = self
                .cpu_buckets
                .lock()
                .expect("perf probe cpu buckets poisoned");
            buckets
                .iter()
                .map(|(label, bucket)| (label.clone(), bucket.clone()))
                .collect::<Vec<_>>()
        };
        cpu_rows.sort_by(|(_, left), (_, right)| {
            right
                .total_ns
                .cmp(&left.total_ns)
                .then_with(|| right.max_ns.cmp(&left.max_ns))
        });
        for (label, bucket) in cpu_rows.into_iter().take(self.top_n) {
            let avg_ns = if bucket.count == 0 {
                0
            } else {
                bucket.total_ns / u128::from(bucket.count)
            };
            tracing::info!(
                target: "weaver::perf_probe",
                bucket = %label,
                count = bucket.count,
                cpu_total_ms = ns_to_ms(bucket.total_ns),
                cpu_avg_us = ns_to_us(avg_ns),
                cpu_max_ms = ns_to_ms(bucket.max_ns),
                "weaver hot-path CPU bucket"
            );
        }

        let mut value_rows = {
            let buckets = self
                .value_buckets
                .lock()
                .expect("perf probe value buckets poisoned");
            buckets
                .iter()
                .map(|(label, bucket)| (label.clone(), bucket.clone()))
                .collect::<Vec<_>>()
        };
        value_rows.sort_by(|(_, left), (_, right)| {
            right
                .total_ns
                .cmp(&left.total_ns)
                .then_with(|| right.max_ns.cmp(&left.max_ns))
        });
        for (label, bucket) in value_rows.into_iter().take(self.top_n) {
            let avg = if bucket.count == 0 {
                0
            } else {
                bucket.total_ns / u128::from(bucket.count)
            };
            tracing::info!(
                target: "weaver::perf_probe",
                bucket = %label,
                count = bucket.count,
                total = bucket.total_ns,
                avg = avg,
                max = bucket.max_ns,
                "weaver hot-path value bucket"
            );
        }
    }
}

fn ns_to_ms(ns: u128) -> u64 {
    u64::try_from(ns / 1_000_000).unwrap_or(u64::MAX)
}

fn ns_to_us(ns: u128) -> u64 {
    u64::try_from(ns / 1_000).unwrap_or(u64::MAX)
}

// Cumulative process (or thread) CPU time split by mode.
#[derive(Clone, Copy)]
pub struct CpuUsage {
    user: Duration,
    system: Duration,
}

impl CpuUsage {
    pub(crate) fn total(self) -> Duration {
        self.user.saturating_add(self.system)
    }

    pub fn user(self) -> Duration {
        self.user
    }

    // Time in the kernel: system calls, and page faults served.
    pub fn system(self) -> Duration {
        self.system
    }

    pub fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            user: self.user.saturating_sub(earlier.user),
            system: self.system.saturating_sub(earlier.system),
        }
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn cpu_util_pct(cpu: Duration, wall: Duration) -> u64 {
    let wall_ms = wall.as_millis();
    if wall_ms == 0 {
        return 0;
    }
    u64::try_from(cpu.as_millis().saturating_mul(100) / wall_ms).unwrap_or(u64::MAX)
}

// Cumulative CPU time consumed by this process. Shared with
// `runtime::process_metrics`, which samples it at scrape time.
#[cfg(unix)]
pub(crate) fn process_cpu_usage() -> Option<CpuUsage> {
    process_counters().map(|counters| counters.cpu)
}

// The process's CPU time so far, user and kernel apart, and the page faults
// it has taken, soft and hard together: one call where the system gives
// both. A repair reads it at its plan and at its end, on its own thread.
#[derive(Clone, Copy)]
pub struct ProcessCounters {
    pub cpu: CpuUsage,
    pub faults: Option<u64>,
}

#[cfg(unix)]
pub fn process_counters() -> Option<ProcessCounters> {
    let mut usage = MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: `getrusage` fills the struct it is given and nothing else.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    // SAFETY: a zero return means the struct was filled.
    let usage = unsafe { usage.assume_init() };
    let soft = u64::try_from(usage.ru_minflt).unwrap_or(0);
    let hard = u64::try_from(usage.ru_majflt).unwrap_or(0);
    Some(ProcessCounters {
        cpu: CpuUsage {
            user: timeval_to_duration(usage.ru_utime),
            system: timeval_to_duration(usage.ru_stime),
        },
        faults: Some(soft.saturating_add(hard)),
    })
}

#[cfg(windows)]
pub fn process_counters() -> Option<ProcessCounters> {
    use windows_sys::Win32::System::ProcessStatus::{
        GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    let cpu = process_cpu_usage()?;
    // SAFETY: the struct is plain data, for which all zeroes is valid.
    let mut counters: PROCESS_MEMORY_COUNTERS = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
    counters.cb = size;
    // SAFETY: the pseudo-handle needs no closing and the buffer is exactly
    // the size the call is told it is.
    let ok = unsafe { GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, size) };
    Some(ProcessCounters {
        cpu,
        faults: (ok != 0).then_some(u64::from(counters.PageFaultCount)),
    })
}

#[cfg(not(any(unix, windows)))]
pub fn process_counters() -> Option<ProcessCounters> {
    None
}

#[cfg(unix)]
fn timeval_to_duration(timeval: libc::timeval) -> Duration {
    let seconds = u64::try_from(timeval.tv_sec).unwrap_or(0);
    let micros = u32::try_from(timeval.tv_usec).unwrap_or(0).min(999_999);
    Duration::new(seconds, micros.saturating_mul(1_000))
}

// Cumulative CPU time consumed by this process. Shared with
// `runtime::process_metrics`, which samples it at scrape time.
#[cfg(windows)]
pub(crate) fn process_cpu_usage() -> Option<CpuUsage> {
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};

    let mut times = [zero_filetime(); 4];
    let [creation, exit, kernel, user] = &mut times;
    // SAFETY: the pseudo-handle is always valid for the current process and
    // all four out-pointers reference live FILETIME slots.
    let rc = unsafe { GetProcessTimes(GetCurrentProcess(), creation, exit, kernel, user) };
    if rc == 0 {
        return None;
    }
    Some(CpuUsage {
        user: filetime_to_duration(times[3]),
        system: filetime_to_duration(times[2]),
    })
}

#[cfg(windows)]
fn zero_filetime() -> windows_sys::Win32::Foundation::FILETIME {
    windows_sys::Win32::Foundation::FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    }
}

// FILETIME counts 100 ns ticks. Granularity is the scheduler tick (~15.6 ms),
// which is fine for the aggregated deltas the probes report.
#[cfg(windows)]
fn filetime_to_duration(filetime: windows_sys::Win32::Foundation::FILETIME) -> Duration {
    let ticks = ((filetime.dwHighDateTime as u64) << 32) | filetime.dwLowDateTime as u64;
    Duration::from_nanos(ticks.saturating_mul(100))
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn process_cpu_usage() -> Option<CpuUsage> {
    None
}

#[cfg(unix)]
fn thread_cpu_time() -> Option<Duration> {
    let mut timespec = MaybeUninit::<libc::timespec>::uninit();
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, timespec.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    let timespec = unsafe { timespec.assume_init() };
    timespec_to_duration(timespec)
}

#[cfg(unix)]
fn timespec_to_duration(timespec: libc::timespec) -> Option<Duration> {
    let seconds = u64::try_from(timespec.tv_sec).ok()?;
    let nanos = u32::try_from(timespec.tv_nsec).ok()?.min(999_999_999);
    Some(Duration::new(seconds, nanos))
}

#[cfg(windows)]
fn thread_cpu_time() -> Option<Duration> {
    use windows_sys::Win32::System::Threading::{GetCurrentThread, GetThreadTimes};

    let mut times = [zero_filetime(); 4];
    let [creation, exit, kernel, user] = &mut times;
    // SAFETY: the pseudo-handle is always valid for the current thread and
    // all four out-pointers reference live FILETIME slots.
    let rc = unsafe { GetThreadTimes(GetCurrentThread(), creation, exit, kernel, user) };
    if rc == 0 {
        return None;
    }
    Some(filetime_to_duration(times[2]).saturating_add(filetime_to_duration(times[3])))
}

#[cfg(not(any(unix, windows)))]
fn thread_cpu_time() -> Option<Duration> {
    None
}

fn classify_sql(template: &str) -> String {
    let lower = template.to_ascii_lowercase();
    if lower.contains("update active_jobs") && lower.contains("download_state") {
        return "active_jobs_runtime".to_string();
    }
    if lower.contains("with active_file_complete_active") {
        return "complete_file".to_string();
    }
    if lower.contains("with active_extracted_member_active") {
        return "add_extracted_member".to_string();
    }

    for (needle, label) in [
        ("pg_advisory_xact_lock", "advisory_lock"),
        (
            "bandwidth_usage_minute_buckets",
            "bandwidth_usage_minute_buckets",
        ),
        ("pragma", "pragma"),
    ] {
        if lower.contains(needle) {
            return label.to_string();
        }
    }

    for table in [
        "active_file_progress",
        "active_file_identities",
        "active_extracted",
        "active_detected_archives",
        "active_files",
        "job_nzbs",
        "active_job_outlines",
        "active_jobs",
        "job_events",
        "integration_events",
        "job_history_archived_files",
        "job_sent_files",
        "job_history_files",
        "job_history_incomplete_files",
        "job_history_completed_files",
        "cross_seed_excluded_categories",
        "cross_seed_excluded_tags",
        "cross_seed_usenet_files",
        "cross_seed_usenet_jobs",
        "job_history",
        "settings",
        "servers",
    ] {
        if lower.contains(table) {
            return table_operation_label(&lower, table);
        }
    }
    if lower.contains("rss_") {
        return "rss".to_string();
    }

    match lower.split_whitespace().next() {
        Some("select") => dynamic_sql_label(&lower, "select"),
        Some("insert") => dynamic_sql_label(&lower, "insert"),
        Some("update") => dynamic_sql_label(&lower, "update"),
        Some("delete") => dynamic_sql_label(&lower, "delete"),
        Some("with") => dynamic_sql_label(&lower, "with"),
        Some("pragma") => "pragma".to_string(),
        Some("vacuum") => "vacuum".to_string(),
        Some("create") => "create".to_string(),
        Some("alter") => "alter".to_string(),
        Some("drop") => "drop".to_string(),
        _ => "other".to_string(),
    }
}

fn table_operation_label(lower_sql: &str, table: &str) -> String {
    let operation = if lower_sql.contains(&format!("insert into {table}")) {
        "insert"
    } else if lower_sql.contains(&format!("update {table}")) {
        "update"
    } else if lower_sql.contains(&format!("delete from {table}")) {
        "delete"
    } else if lower_sql.contains(&format!("from {table}")) {
        "select"
    } else {
        "touch"
    };
    format!("{table}.{operation}")
}

fn dynamic_sql_label(lower_sql: &str, operation: &'static str) -> String {
    if let Some(table) = first_table_after(lower_sql, "insert into") {
        return format!("insert.{table}");
    }
    if let Some(table) = first_table_after(lower_sql, "update") {
        return format!("update.{table}");
    }
    if let Some(table) = first_table_after(lower_sql, "delete from") {
        return format!("delete.{table}");
    }
    if let Some(table) = first_table_after(lower_sql, "from") {
        return format!("{operation}.{table}");
    }
    operation.to_string()
}

fn first_table_after(lower_sql: &str, marker: &str) -> Option<String> {
    let index = lower_sql.find(marker)?;
    let rest = lower_sql[index + marker.len()..].trim_start();
    let token = rest.split_whitespace().next()?;
    let table = token
        .trim_matches(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '.'))
        .trim_start_matches("only.")
        .trim_start_matches("public.")
        .to_string();
    if table.is_empty() { None } else { Some(table) }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A scope opened on a per-article path reads the clock only when there is
    // a profile to record into.
    #[test]
    fn a_scope_reads_the_clock_only_while_profiling_is_on() {
        let before = scope_clock_reads();
        for _ in 0..3 {
            let _scope = scope("test.scope");
            let _owned = owned_scope("test.owned_scope".to_string());
        }
        assert_eq!(
            scope_clock_reads() - before,
            if enabled() { 6 } else { 0 },
            "a scope opened with profiling off must not read the clock"
        );
    }
}
