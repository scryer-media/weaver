// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::history::delete_queue::HistoryDeleteQueueQueries;
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::Database;
use crate::SchedulerHandle;
use crate::persistence::sql_runtime::SqlEngine;
use crate::runtime::StartupDiskGate;
use crate::settings::SharedConfig;
use weaver_server_db::persistence::maintenance::DbMaintenanceOptions;
use weaver_server_rules_jobs::Rules;

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);
const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const STALE_STAGING_TTL: Duration = Duration::from_secs(24 * 60 * 60);

// The first pass waits for `startup_disk_work` to open: a database
// checkpoint and a staging sweep at the same moment as the startup disk probe
// would skew the probe and stall the disk while the service comes up.
pub fn spawn_maintenance_worker(
    db: Database,
    complete_dir: PathBuf,
    handle: SchedulerHandle,
    config: SharedConfig,
    startup_disk_work: StartupDiskGate,
    posting: crate::posting::PostingService,
    rules: Arc<Rules>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        startup_disk_work.wait().await;
        run_maintenance_pass(db.clone(), staging_roots(&complete_dir, &config).await).await;
        run_job_files_sweep(&handle, &config).await;
        run_history_retention(&db, &config, &posting, &rules).await;

        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + MAINTENANCE_INTERVAL,
            MAINTENANCE_INTERVAL,
        );
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            interval.tick().await;
            run_maintenance_pass(db.clone(), staging_roots(&complete_dir, &config).await).await;
            run_job_files_sweep(&handle, &config).await;
            run_history_retention(&db, &config, &posting, &rules).await;
        }
    })
}

// History entries older than the retention setting go to the durable delete
// queue, without their files.
async fn run_history_retention(
    db: &Database,
    config: &SharedConfig,
    posting: &crate::posting::PostingService,
    rules: &Rules,
) {
    // Torrent jobs share the upload tables: they are pruned while either
    // kind is on.
    let (days, uploads_on) = {
        let config = config.read().await;
        (
            config.history_retention_days(),
            config.posting.enabled || config.torrent.enabled,
        )
    };
    if days == 0 {
        return;
    }
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64);
    let db = db.clone();
    match tokio::task::spawn_blocking(move || db.prune_history_by_age(days, now)).await {
        Ok(Ok(0)) => {}
        Ok(Ok(queued)) => {
            tracing::info!(
                days,
                queued,
                "queued history past its retention for deletion"
            );
        }
        Ok(Err(error)) => {
            tracing::warn!(error = %error, "history retention pass failed");
        }
        Err(error) => {
            tracing::warn!(error = %error, "history retention worker panicked");
        }
    }

    let now_ms = now.saturating_mul(1000);
    prune_rule_actions(rules, days, now_ms).await;

    // Settled upload jobs follow the same setting, with their NZB and
    // .torrent files, through the posting service so the presence of jobs
    // follows a prune. While posting and torrents are off nothing of it is
    // read.
    if !uploads_on {
        return;
    }
    match posting.prune_settled(days, now_ms).await {
        Ok(0) => {}
        Ok(pruned) => {
            tracing::info!(days, pruned, "removed upload jobs past their retention");
        }
        Err(error) => {
            tracing::warn!(error = %error, "upload retention pass failed");
        }
    }
}

// What rules did is kept as long as the history is, and goes a batch at a
// time.
async fn prune_rule_actions(rules: &Rules, days: u32, now_ms: i64) {
    let before_ms = now_ms.saturating_sub(i64::from(days) * DAY_MS);
    let mut pruned = 0_u64;
    loop {
        match rules.prune_actions(before_ms).await {
            Ok(0) => break,
            Ok(batch) => pruned += u64::from(batch),
            Err(error) => {
                tracing::warn!(error = %error, "rule action retention pass failed");
                break;
            }
        }
        tokio::task::yield_now().await;
    }
    if pruned > 0 {
        tracing::info!(days, pruned, "removed rule actions past their retention");
    }
}

// Every directory a job stages under: the complete directory and each
// category's folder.
async fn staging_roots(complete_dir: &Path, config: &SharedConfig) -> Vec<PathBuf> {
    crate::pipeline::queue::destination_roots(complete_dir, &config.read().await.categories)
}

async fn run_maintenance_pass(db: Database, staging_roots: Vec<PathBuf>) {
    match db.datastore().engine() {
        SqlEngine::Sqlite => {
            let sqlite_db = db.clone();
            match tokio::task::spawn_blocking(move || {
                sqlite_db.run_sqlite_maintenance_pass(DbMaintenanceOptions::default())
            })
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(error = %error, "sqlite maintenance pass failed");
                }
                Err(error) => {
                    tracing::warn!(error = %error, "sqlite maintenance worker panicked");
                }
            }
        }
        SqlEngine::Postgres => {
            // Postgres autovacuum reclaims space, but it will not refresh planner
            // statistics on a predictable cadence for our churny hot tables, so
            // run per-table ANALYZE at the same maintenance interval. ANALYZE is
            // cheap; VACUUM is intentionally left to autovacuum.
            let postgres_db = db.clone();
            match tokio::task::spawn_blocking(move || postgres_db.run_postgres_maintenance_pass())
                .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(error = %error, "postgres maintenance pass failed");
                }
                Err(error) => {
                    tracing::warn!(error = %error, "postgres maintenance worker panicked");
                }
            }
        }
    }

    match tokio::task::spawn_blocking(move || run_staging_cleanup(&db, &staging_roots)).await {
        Ok(Ok(report)) if report.removed_count > 0 => {
            tracing::info!(
                staging_dirs_removed = report.removed_count,
                staging_bytes_removed = report.removed_bytes,
                "stale staging cleanup complete"
            );
        }
        Ok(Ok(report)) => {
            tracing::debug!(
                staging_dirs_removed = report.removed_count,
                staging_bytes_removed = report.removed_bytes,
                "stale staging cleanup complete"
            );
        }
        Ok(Err(error)) => {
            tracing::warn!(error = %error, "stale staging cleanup failed");
        }
        Err(error) => {
            tracing::warn!(error = %error, "stale staging cleanup worker panicked");
        }
    }
}

// What jobs left on disk a day ago: a failed job's files when the setting
// asks for it, measured from when the job failed, and a marked working
// directory of a job with no row, measured from when its marker was written.
async fn run_job_files_sweep(handle: &SchedulerHandle, config: &SharedConfig) {
    let now = SystemTime::now();
    let delete_failed = config.read().await.delete_failed_job_files();
    let cutoff = now
        .checked_sub(STALE_STAGING_TTL)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let failed_finished_by = delete_failed.then(|| {
        cutoff
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs() as i64)
    });
    handle.sweep_job_files(failed_finished_by, cutoff).await;
}

fn run_staging_cleanup(
    db: &Database,
    staging_roots: &[PathBuf],
) -> Result<StagingCleanupReport, String> {
    let recorded_job_ids = db.recorded_job_ids().map_err(|error| error.to_string())?;
    let mut report = StagingCleanupReport::default();
    for root in staging_roots {
        let one = cleanup_stale_staging_dirs(root, &recorded_job_ids, STALE_STAGING_TTL)
            .map_err(|error| error.to_string())?;
        report.removed_count += one.removed_count;
        report.removed_bytes = report.removed_bytes.saturating_add(one.removed_bytes);
    }
    Ok(report)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct StagingCleanupReport {
    removed_count: u64,
    removed_bytes: u64,
}

// Per-job roots swept for directories whose job is gone: no live job and no
// history record names it. A job in the history still owns what its
// directories hold, such as a failed job's delivery that could not go back
// to its working directory, and a history delete is what lets it go.
//
// Direct unpack stages its members outside the conventional tree so a demotion
// can delete them without the conventional extractor ever seeing them — which
// also means nothing in the job lifecycle deletes them after a crash. Both
// roots are keyed by job id and orphan the same way, so they sweep the same
// way.
const SWEPT_STAGING_ROOTS: [&str; 2] = [".weaver-staging", ".weaver-direct-unpack"];

fn cleanup_stale_staging_dirs(
    complete_dir: &Path,
    recorded_job_ids: &HashSet<u64>,
    ttl: Duration,
) -> io::Result<StagingCleanupReport> {
    cleanup_stale_staging_dirs_at(complete_dir, recorded_job_ids, ttl, SystemTime::now())
}

fn cleanup_stale_staging_dirs_at(
    complete_dir: &Path,
    recorded_job_ids: &HashSet<u64>,
    ttl: Duration,
    now: SystemTime,
) -> io::Result<StagingCleanupReport> {
    let mut report = StagingCleanupReport::default();
    for root in SWEPT_STAGING_ROOTS {
        let one = cleanup_stale_staging_root(&complete_dir.join(root), recorded_job_ids, ttl, now)?;
        report.removed_count += one.removed_count;
        report.removed_bytes = report.removed_bytes.saturating_add(one.removed_bytes);
    }
    Ok(report)
}

fn cleanup_stale_staging_root(
    staging_root: &Path,
    recorded_job_ids: &HashSet<u64>,
    ttl: Duration,
    now: SystemTime,
) -> io::Result<StagingCleanupReport> {
    let mut report = StagingCleanupReport::default();
    let entries = match fs::read_dir(staging_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(report),
        Err(error) => return Err(error),
    };

    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let metadata = match entry.metadata() {
            Ok(metadata) if metadata.is_dir() => metadata,
            Ok(_) => continue,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let Some(job_id) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u64>().ok())
        else {
            continue;
        };
        if recorded_job_ids.contains(&job_id) {
            continue;
        }
        let age = match metadata.modified().and_then(|modified| {
            now.duration_since(modified)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        }) {
            Ok(age) => age,
            Err(error) => {
                tracing::debug!(
                    path = %path.display(),
                    error = %error,
                    "skipping stale staging cleanup because directory mtime is uncertain"
                );
                continue;
            }
        };
        if age < ttl {
            continue;
        }

        let scan = match scan_staging_tree(&path, &metadata) {
            Ok(scan) => scan,
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %error,
                    "skipping stale staging cleanup because staging tree scan failed"
                );
                continue;
            }
        };
        let newest_age = match now.duration_since(scan.newest_modified) {
            Ok(age) => age,
            Err(error) => {
                tracing::debug!(
                    path = %path.display(),
                    error = %error,
                    "skipping stale staging cleanup because staging tree mtime is in the future"
                );
                continue;
            }
        };
        if newest_age < ttl {
            continue;
        }

        let removed_bytes = scan.bytes;
        fs::remove_dir_all(&path)?;
        report.removed_count += 1;
        report.removed_bytes = report.removed_bytes.saturating_add(removed_bytes);
    }

    Ok(report)
}

#[derive(Debug, Clone, Copy)]
struct StagingTreeScan {
    bytes: u64,
    newest_modified: SystemTime,
}

fn scan_staging_tree(path: &Path, root_metadata: &fs::Metadata) -> io::Result<StagingTreeScan> {
    let mut scan = StagingTreeScan {
        bytes: 0,
        newest_modified: root_metadata.modified()?,
    };
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let metadata = entry.metadata()?;
            let modified = metadata.modified()?;
            if modified > scan.newest_modified {
                scan.newest_modified = modified;
            }
            if metadata.is_dir() {
                stack.push(entry.path());
            } else if metadata.is_file() {
                scan.bytes = scan.bytes.saturating_add(metadata.len());
            }
        }
    }
    Ok(scan)
}

#[cfg(test)]
mod tests;
