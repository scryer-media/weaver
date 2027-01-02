// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the SQLite page cache and the memory map buy the server's own reads
// and writes, on the disk the database sits on. A database of a large
// install is seeded once at WEAVER_BENCH_SQLITE_PATH, through the server's
// own migrations and repositories. Each configuration then runs in a process
// of its own over a fresh copy of it, with the server's pool, and reports:
//
//   first       each operation's first run in a fresh process, one sample
//               per process
//   cold cache  every connection's page cache emptied before each run; the
//               operating system still has the pages
//   quiet       warm, no write to the database between runs
//   written     warm, one small committed write before every run
//
// The copy is a new file. Where the file system clones (APFS), nothing of it
// is in the operating system's cache, so `first` reads the disk. Elsewhere
// the copy leaves its pages cached, and `first` reads the disk only on Linux
// as root, where the harness drops the caches.
//
// WEAVER_BENCH_SQLITE_PATH=/path/on/the/disk/weaver.db \
//   cargo nextest run --locked --cargo-profile matrix -p weaver-server-core \
//   --run-ignored only --no-capture \
//   -E 'test(=persistence::sqlite_cache_bench::sqlite_cache_table)'
//
// WEAVER_BENCH_SQLITE_CACHE_MIB and WEAVER_BENCH_SQLITE_MMAP_MIB (comma
// separated) replace the sizes, WEAVER_BENCH_SQLITE_REPEATS the processes
// per configuration, WEAVER_SQLITE_MAX_CONNECTIONS the pool.

use crate::history::event_kind::EventKind;
use crate::jobs::model::HistoryStatus;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sqlx::Row;

use super::Database;
use super::sql_runtime::StoreDatastore;
use crate::bandwidth::persistence::BandwidthPersistenceInternalQueries;
use crate::bandwidth::queries::BandwidthQueries;
use crate::history::nzbget_state::HistoryNzbgetStateQueries;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::history::timeline::HistoryTimelineQueries;
use crate::history::{HistoryFilter, HistoryOrder, HistoryOrderKey, JobEvent};
use crate::ingest::outline::{NzbOutline, OutlineFile};
use crate::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
use crate::jobs::graph_checkpoint::{Delta, JobsGraphCheckpointInternalQueries, PartRow};
use crate::jobs::outline_persistence::JobsOutlinePersistenceInternalQueries;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use crate::operations::async_ops::OperationsAsyncOpsQueries;
use crate::operations::metrics_store::{
    JobStatusCounts, MetricsHistoryTier, MetricsHistoryWritePlan, OperationsMetricsStoreQueries,
};
use crate::operations::usage_history::{
    OperationsUsageHistoryQueries, UsageConsumerKind, UsageCounts, UsageDayRow, UsageFlush,
};
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::{ActiveJob, JobHistoryRow, JobId, StateError};

const PATH: &str = "WEAVER_BENCH_SQLITE_PATH";
const CACHES: &str = "WEAVER_BENCH_SQLITE_CACHE_MIB";
const MMAPS: &str = "WEAVER_BENCH_SQLITE_MMAP_MIB";
const REPEATS: &str = "WEAVER_BENCH_SQLITE_REPEATS";
// Set for the process that measures one configuration: its page cache and
// its memory map in MiB, and the copy it runs over.
const ONE: &str = "WEAVER_BENCH_SQLITE_ONE";
const COPY: &str = "WEAVER_BENCH_SQLITE_COPY";
// How a measuring process marks its report among the runner's lines.
const REPORT: &str = "sqlite-cache-report ";

const ACTIVE_JOBS: u64 = 10_000;
const HISTORY_JOBS: u64 = 50_000;
const EVENTS_PER_JOB: u64 = 20;
const LONG_JOBS: u64 = 20;
const EVENTS_PER_LONG_JOB: u64 = 5_000;
const USAGE_DAYS: i64 = 400;
const BANDWIDTH_MINUTES: i64 = 60 * 24 * 40;
const METRICS_POINTS: i64 = 6 * 60 * 24;
// The first history job's id: live jobs sit below it.
const FIRST_HISTORY: u64 = 1_000_000;
const NOW: i64 = 1_797_000_000;
const RUNS: usize = 64;

const STAGE_KINDS: &[EventKind] = &[
    EventKind::DownloadStarted,
    EventKind::DownloadFinished,
    EventKind::JobVerificationStarted,
    EventKind::JobVerificationComplete,
    EventKind::RepairStarted,
    EventKind::RepairComplete,
];
const KINDS: &[EventKind] = &[
    EventKind::JobCreated,
    EventKind::DownloadStarted,
    EventKind::DownloadFinished,
    EventKind::JobVerificationStarted,
    EventKind::JobVerificationComplete,
    EventKind::FileComplete,
    EventKind::ExtractionMemberStarted,
    EventKind::ExtractionMemberFinished,
    EventKind::ExtractionComplete,
    EventKind::JobCompleted,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Op {
    HistoryPage,
    HistoryPageDeep,
    HistoryPageByName,
    HistorySearch,
    HistoryCounts,
    HistoryDetail,
    EventsPage,
    EventsPageLong,
    ActiveJobDetail,
    QueueDuplicates,
    NzbgetHistory,
    Overview,
    MetricsChart,
    BandwidthWindow,
    StartupQueue,
    WriteEvents,
    WriteCheckpoint,
    WriteJobRuntime,
    WriteUsage,
    WriteMetrics,
}

const READS: &[Op] = &[
    Op::HistoryPage,
    Op::HistoryPageDeep,
    Op::HistoryPageByName,
    Op::HistorySearch,
    Op::HistoryCounts,
    Op::HistoryDetail,
    Op::EventsPage,
    Op::EventsPageLong,
    Op::ActiveJobDetail,
    Op::QueueDuplicates,
    Op::NzbgetHistory,
    Op::Overview,
    Op::MetricsChart,
    Op::BandwidthWindow,
];
// Read once, when the server starts: never warm.
const STARTUP_READS: &[Op] = &[Op::StartupQueue];
const WRITES: &[Op] = &[
    Op::WriteEvents,
    Op::WriteCheckpoint,
    Op::WriteJobRuntime,
    Op::WriteUsage,
    Op::WriteMetrics,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Phase {
    First,
    ColdCache,
    Quiet,
    Written,
}

#[derive(Debug, Serialize, Deserialize)]
struct Report {
    connections: usize,
    resident_open_mib: Option<f64>,
    resident_end_mib: Option<f64>,
    footprint_end_mib: Option<f64>,
    // Seconds.
    samples: Vec<(Op, Phase, Vec<f64>)>,
}

fn sizes(name: &str, default: &[u64]) -> Vec<u64> {
    match std::env::var(name) {
        Ok(list) => list
            .split(',')
            .map(|size| size.trim().parse().expect("a size in MiB"))
            .collect(),
        Err(_) => default.to_vec(),
    }
}

fn random(bytes: usize) -> Vec<u8> {
    let mut out = vec![0; bytes];
    getrandom::fill(&mut out).unwrap();
    out
}

fn history_row(index: u64) -> JobHistoryRow {
    let id = FIRST_HISTORY + index;
    let status = match index % 20 {
        0 | 1 => HistoryStatus::Failed,
        2 => HistoryStatus::Partial,
        _ => HistoryStatus::Complete,
    };
    let total = 700_000_000 + (index * 7_919 % 40_000) * 1_000_000;
    // A name whose order is not the order the jobs finished in.
    let scattered = index.wrapping_mul(2_654_435_761) % 1_000_003;
    let finished = NOW - ((HISTORY_JOBS - index) * 600) as i64;
    JobHistoryRow {
        job_id: id,
        job_hash: Some(random(32)),
        name: format!("Release.{scattered:07}.A.Descriptive.Name.With.Several.Words.x64-GROUP"),
        status,
        failure_cause: None,
        error_message: (status == HistoryStatus::Failed)
            .then(|| "repair failed: not enough recovery blocks".to_string()),
        total_bytes: total,
        downloaded_bytes: total,
        optional_recovery_bytes: total / 10,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000 - (index % 50) as u32,
        category: Some(format!("category-{}", index % 6)),
        output_dir: Some(format!("/data/complete/category-{}/{id}", index % 6)),
        nzb_path: Some(format!("/data/nzb/{id}.nzb")),
        created_at: finished - 900,
        completed_at: finished,
        metadata: Arc::from(vec![
            ("source".to_string(), "api".to_string()),
            ("client_request_id".to_string(), format!("request-{id}")),
            ("priority".to_string(), "NORMAL".to_string()),
        ]),
        server_attribution: None,
        protocol: Default::default(),
        archived_at: None,
        output_share: None,
        failure: None,
    }
}

fn event(job_id: u64, index: u64) -> JobEvent {
    JobEvent {
        job_id,
        timestamp: NOW - 1_000_000 + index as i64,
        kind: KINDS[(index % KINDS.len() as u64) as usize].into(),
        message: format!("job {job_id}: step {index} of the job finished for its member file"),
        file_id: index.is_multiple_of(3).then(|| format!("{job_id}:{index}")),
    }
}

fn metrics_point(db: &Database, at: i64, value: u64, plan: MetricsHistoryWritePlan) {
    let mut snapshot = crate::PipelineMetrics::new().snapshot();
    snapshot.bytes_downloaded = value * 1_234_567;
    snapshot.bytes_decoded = value * 1_200_001;
    snapshot.current_download_speed = 90_000_000 + value * 7_919 % 9_000_000;
    snapshot.download_queue_depth = (value * 31 % 5_000) as usize;
    db.record_metrics_history_point(at, &snapshot, &JobStatusCounts::EMPTY, plan)
        .unwrap();
}

fn no_rollup() -> MetricsHistoryWritePlan {
    MetricsHistoryWritePlan {
        rollup_5m_bucket: None,
        rollup_1h_bucket: None,
        prune_raw: false,
        prune_5m: false,
        prune_1h: false,
    }
}

fn usage_rows(day: jiff::civil::Date) -> Vec<UsageDayRow> {
    let mut rows = Vec::new();
    for (kind, consumers) in [
        (UsageConsumerKind::Server, 8),
        (UsageConsumerKind::Category, 6),
        (UsageConsumerKind::Stage, 5),
        (UsageConsumerKind::Job, 2),
    ] {
        for consumer in 0..consumers {
            rows.push(UsageDayRow {
                day: Some(day),
                kind,
                consumer_id: format!("{consumer}"),
                counts: UsageCounts {
                    bytes: 5_000_000_000,
                    articles_tried: 7_000,
                    articles_succeeded: 6_990,
                    events: 25,
                    ..UsageCounts::default()
                },
            });
        }
    }
    rows
}

fn today() -> jiff::civil::Date {
    jiff::Timestamp::from_second(NOW)
        .unwrap()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date()
}

// Seeded under another name and renamed whole, so a database at `path` is a
// complete one.
fn seed(path: &Path) {
    if path.exists() {
        return;
    }
    let started = Instant::now();
    let partial = path.with_extension("seeding");
    for suffix in ["", "-wal", "-shm"] {
        let mut file = partial.clone().into_os_string();
        file.push(suffix);
        let _ = std::fs::remove_file(file);
    }
    let db = Database::open(&partial).unwrap();
    for index in 1..=ACTIVE_JOBS {
        let job_id = JobId(index);
        db.create_active_job(&ActiveJob {
            job_id,
            nzb_hash: random(32).try_into().unwrap(),
            nzb_path: format!("/data/nzb/{index}.nzb").into(),
            nzb_zstd: random(16 * 1024),
            output_dir: weaver_server_disk::store::Location::local(format!("/data/work/{index}")),
            created_at: NOW as u64 - index,
            category: Some(format!("category-{}", index % 6)),
            metadata: vec![("priority".to_string(), "NORMAL".to_string())],
            status: crate::jobs::model::ActiveStatus::Queued,
            download_state: crate::jobs::model::DownloadState::Queued,
            post_state: crate::jobs::model::PostState::Idle,
            run_state: crate::jobs::model::RunState::Active,
            paused_resume_status: None,
            paused_resume_download_state: None,
            paused_resume_post_state: None,
            password_override: None,
            supplied_password_candidates: Vec::new(),
        })
        .unwrap();
        db.write_job_outline(
            job_id,
            &NzbOutline {
                title: Some(format!("Queued.Release.{index}")),
                password: None,
                files: (0..40)
                    .map(|file| OutlineFile {
                        full_name: format!("queued.release.{index}.part{file:03}.rar"),
                        groups: vec!["alt.binaries.example".to_string()],
                        date: NOW as u64,
                        articles: 140,
                        bytes: 100_000_000,
                    })
                    .collect(),
            },
        )
        .unwrap();
    }
    for index in 0..HISTORY_JOBS {
        db.insert_job_history(&history_row(index)).unwrap();
    }
    // Four jobs at a time write their events side by side.
    for group in (0..HISTORY_JOBS).step_by(4) {
        let events = (0..EVENTS_PER_JOB)
            .flat_map(|index| (0..4).map(move |job| event(FIRST_HISTORY + group + job, index)))
            .collect::<Vec<_>>();
        db.insert_job_events(&events).unwrap();
    }
    for job in 0..LONG_JOBS {
        let events = (0..EVENTS_PER_LONG_JOB)
            .map(|index| event(FIRST_HISTORY + job * 100, EVENTS_PER_JOB + index))
            .collect::<Vec<_>>();
        db.insert_job_events(&events).unwrap();
    }
    for age in (0..USAGE_DAYS).rev() {
        db.write_usage_flush(&UsageFlush {
            rows: usage_rows(today() - jiff::Span::new().days(age)),
            fold_before: None,
            expire_removed_at: None,
        })
        .unwrap();
    }
    let minutes = (0..BANDWIDTH_MINUTES)
        .map(|age| (NOW / 60 - age, 400_000_000))
        .collect::<Vec<_>>();
    for chunk in minutes.chunks(1_000) {
        db.add_bandwidth_usage_minutes(chunk).unwrap();
    }
    for index in 0..METRICS_POINTS {
        let at = NOW - (METRICS_POINTS - index) * 10;
        let plan = if index % 30 == 0 {
            MetricsHistoryWritePlan::eager(at)
        } else {
            no_rollup()
        };
        metrics_point(&db, at, index as u64, plan);
    }
    db.close().unwrap();
    std::fs::rename(&partial, path).unwrap();
    println!("seeded in {:.0} s", started.elapsed().as_secs_f64());
}

fn pool(db: &Database) -> sqlx::SqlitePool {
    match db.datastore() {
        StoreDatastore::Sqlite { pool, .. } => pool,
        StoreDatastore::Postgres { .. } => panic!("the bench opens a SQLite file"),
    }
}

// Run `statements` on every connection of the pool, all held at once so
// each is a different one, and answer how many there are.
fn on_every_connection(db: &Database, statements: Vec<String>) -> usize {
    let pool = pool(db);
    db.run_sql_blocking_read(async move {
        let failed = |error: sqlx::Error| StateError::Database(error.into());
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.map_err(failed)?);
        }
        for connection in &mut held {
            for statement in &statements {
                sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
                    .fetch_all(&mut **connection)
                    .await
                    .map_err(failed)?;
            }
        }
        Ok(held.len())
    })
    .unwrap()
}

// The sizes every connection now says it has.
fn assert_configured(db: &Database, cache_kib: u64, mmap: u64) {
    let pool = pool(db);
    let read = db
        .run_sql_blocking_read(async move {
            let failed = |error: sqlx::Error| StateError::Database(error.into());
            let mut held = Vec::new();
            for _ in 0..pool.options().get_max_connections() {
                held.push(pool.acquire().await.map_err(failed)?);
            }
            let mut read = Vec::new();
            for connection in &mut held {
                let mut pair = [0_i64; 2];
                for (value, pragma) in pair
                    .iter_mut()
                    .zip(["PRAGMA cache_size", "PRAGMA mmap_size"])
                {
                    *value = sqlx::query(pragma)
                        .fetch_one(&mut **connection)
                        .await
                        .map_err(failed)?
                        .get(0);
                }
                read.push(pair);
            }
            Ok(read)
        })
        .unwrap();
    for pair in read {
        assert_eq!(pair, [-(cache_kib as i64), mmap as i64]);
    }
}

fn history_page(db: &Database, key: HistoryOrderKey, search: Option<&str>, offset: u32) {
    let searched = || HistoryFilter {
        name_contains: search.map(str::to_string),
        ..HistoryFilter::default()
    };
    history_counts(db, search);
    let rows = db
        .list_job_history(&HistoryFilter {
            order: HistoryOrder {
                key,
                descending: true,
            },
            attributes: true,
            limit: Some(50),
            offset: Some(offset),
            ..searched()
        })
        .unwrap();
    let ids = rows.iter().map(|row| row.job_id).collect::<Vec<_>>();
    db.list_history_delete_row_states(&ids).unwrap();
    let jobs = ids.into_iter().map(JobId).collect::<Vec<_>>();
    db.duplicate_summaries(&jobs).unwrap();
}

// The page's three status counts and its two facets.
fn history_counts(db: &Database, search: Option<&str>) {
    let all = HistoryFilter {
        name_contains: search.map(str::to_string),
        ..HistoryFilter::default()
    };
    db.count_job_history(&all).unwrap();
    db.count_job_history(&HistoryFilter {
        statuses: Some(vec![HistoryStatus::Complete]),
        ..all.clone()
    })
    .unwrap();
    db.count_job_history(&HistoryFilter {
        status_not_in: Some(vec![HistoryStatus::Complete]),
        ..all.clone()
    })
    .unwrap();
    db.count_job_history_by_category(&all).unwrap();
    db.count_job_history_by_protocol(&all).unwrap();
}

// `run` numbers this operation's runs in this process, so an operation over
// one job takes another job each time.
fn perform(db: &Database, op: Op, run: usize) {
    let run = run as u64;
    let past = FIRST_HISTORY + 1 + run * 7_919 % (HISTORY_JOBS - 1);
    let live = JobId(1 + run * 7_919 % ACTIVE_JOBS);
    match op {
        Op::HistoryPage => history_page(db, HistoryOrderKey::CompletedAt, None, 0),
        Op::HistoryPageDeep => history_page(db, HistoryOrderKey::CompletedAt, None, 25_000),
        Op::HistoryPageByName => history_page(db, HistoryOrderKey::Name, None, 0),
        Op::HistorySearch => {
            history_page(db, HistoryOrderKey::CompletedAt, Some("release.0000"), 0)
        }
        Op::HistoryCounts => history_counts(db, None),
        Op::HistoryDetail => {
            assert!(db.get_job_history(past).unwrap().is_some());
            db.get_job_events_of_kinds(past, KINDS).unwrap();
        }
        Op::EventsPage => {
            db.get_job_event_records_window(past, 200, 0, None).unwrap();
        }
        Op::EventsPageLong => {
            let long = FIRST_HISTORY + run % LONG_JOBS * 100;
            let page = db.get_job_event_records_window(long, 2_000, 0, None);
            assert_eq!(page.unwrap().len(), 2_000);
        }
        Op::ActiveJobDetail => {
            assert!(db.load_active_job_row(live).unwrap().is_some());
            assert!(db.load_active_job_persisted_nzb(live).unwrap().is_some());
        }
        Op::QueueDuplicates => {
            let first = 1 + run * 256 % (ACTIVE_JOBS - 256);
            let jobs = (first..first + 256).map(JobId).collect::<Vec<_>>();
            db.duplicate_summaries(&jobs).unwrap();
        }
        Op::NzbgetHistory => {
            let rows = db
                .list_job_history(&HistoryFilter {
                    limit: Some(1_000),
                    attributes: true,
                    nzbget_shown_only: true,
                    ..HistoryFilter::default()
                })
                .unwrap();
            let ids = rows.iter().map(|row| row.job_id).collect::<Vec<_>>();
            assert_eq!(ids.len(), 1_000);
            db.nzbget_history_states(&ids).unwrap();
            db.job_post_processing_results_many(&ids).unwrap();
            db.get_job_event_stage_bounds(&ids, STAGE_KINDS).unwrap();
        }
        Op::Overview => {
            let from = today() - jiff::Span::new().days(365);
            db.read_usage_days(Some(from), today(), None).unwrap();
            db.read_usage_totals(None).unwrap();
            db.count_finished_jobs(Some(NOW - 30 * 86_400), NOW)
                .unwrap();
            db.sum_recovery_bytes(Some(NOW - 30 * 86_400), NOW).unwrap();
        }
        Op::MetricsChart => {
            db.read_metrics_history(MetricsHistoryTier::Raw10s, NOW - 6 * 3_600, NOW)
                .unwrap();
        }
        Op::BandwidthWindow => {
            db.sum_metered_bandwidth_usage_minutes(NOW / 60 - 30 * 1_440, NOW / 60 + 1)
                .unwrap();
        }
        Op::StartupQueue => {
            assert_eq!(db.load_active_job_rows().unwrap().len() as u64, ACTIVE_JOBS);
            assert_eq!(
                db.load_job_outlines(None).unwrap().len() as u64,
                ACTIVE_JOBS
            );
        }
        Op::WriteEvents => write_events(db, run, 100),
        Op::WriteCheckpoint => {
            let mut delta = Delta::default();
            for part in 0..8 {
                let key = (run as i64 % 4, part);
                delta.parts.insert(
                    key,
                    Some(PartRow {
                        node: key.0,
                        part: key.1,
                        bytes: random(4 * 1024).into(),
                    }),
                );
            }
            // A few jobs download at a time.
            let job = JobId(1 + run % 8);
            db.save_graph_checkpoint(job, Arc::new(delta)).unwrap();
        }
        Op::WriteJobRuntime => db
            .set_active_job_runtime(
                live,
                crate::jobs::model::ActiveStatus::Downloading,
                Some(crate::jobs::model::DownloadState::Downloading),
                Some(crate::jobs::model::PostState::Idle),
                Some(crate::jobs::model::RunState::Active),
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .unwrap(),
        Op::WriteUsage => {
            db.write_usage_flush(&UsageFlush {
                rows: usage_rows(today()),
                fold_before: None,
                expire_removed_at: None,
            })
            .unwrap();
            db.add_bandwidth_usage_minutes(&[(NOW / 60 + run as i64, 1_000_000)])
                .unwrap();
        }
        Op::WriteMetrics => metrics_point(db, NOW + run as i64 * 10, run, no_rollup()),
    }
}

fn write_events(db: &Database, run: u64, count: u64) {
    let events = (0..count)
        .map(|index| event(1 + run % 8, index))
        .collect::<Vec<_>>();
    db.insert_job_events(&events).unwrap();
}

fn command_line(program: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(program)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

// Resident memory in MiB, as ps reads it: the mapped pages of the file
// count, once per connection that mapped them.
fn resident_mib() -> Option<f64> {
    let kib = command_line("ps", &["-o", "rss=", "-p", &std::process::id().to_string()])?;
    Some(kib.trim().parse::<f64>().ok()? / 1024.0)
}

// The process's own memory in MiB, without clean pages of mapped files;
// None where there is no `footprint` (it is a macOS tool).
fn footprint_mib() -> Option<f64> {
    let text = command_line(
        "footprint",
        &["-f", "bytes", "-p", &std::process::id().to_string()],
    )?;
    let after = text.split("Footprint: ").nth(1)?;
    Some(after.split_whitespace().next()?.parse::<f64>().ok()? / 1024.0 / 1024.0)
}

fn timed(mut run: impl FnMut()) -> f64 {
    let started = Instant::now();
    run();
    started.elapsed().as_secs_f64()
}

fn measure(copy: &Path, cache_mib: u64, mmap_mib: u64) -> Report {
    let db = Database::open(copy).unwrap();
    let (cache_kib, mmap) = (cache_mib * 1024, mmap_mib * 1024 * 1024);
    let connections = on_every_connection(
        &db,
        vec![
            format!("PRAGMA cache_size = -{cache_kib}"),
            format!("PRAGMA mmap_size = {mmap}"),
        ],
    );
    assert_configured(&db, cache_kib, mmap);
    let resident_open_mib = resident_mib();
    let mut runs = BTreeMap::<Op, usize>::new();
    let mut once = |op: Op| {
        let run = runs.entry(op).or_default();
        *run += 1;
        timed(|| perform(&db, op, *run))
    };
    let mut samples = Vec::new();
    for &op in STARTUP_READS.iter().chain(READS) {
        samples.push((op, Phase::First, vec![once(op)]));
    }
    for &op in STARTUP_READS.iter().chain(READS) {
        let runs = (0..RUNS / 4)
            .map(|_| {
                on_every_connection(&db, vec!["PRAGMA shrink_memory".to_string()]);
                once(op)
            })
            .collect();
        samples.push((op, Phase::ColdCache, runs));
    }
    for &op in READS {
        // The pool hands its connections out in turn: every one has run the
        // operation before it is timed.
        for _ in 0..connections * 2 {
            once(op);
        }
        samples.push((op, Phase::Quiet, (0..RUNS).map(|_| once(op)).collect()));
        let written = (0..RUNS)
            .map(|run| {
                write_events(&db, run as u64, 5);
                once(op)
            })
            .collect();
        samples.push((op, Phase::Written, written));
    }
    for &op in WRITES {
        samples.push((
            op,
            Phase::Written,
            (0..RUNS * 2).map(|_| once(op)).collect(),
        ));
    }
    // Every connection ends with what the reads left it.
    for &op in READS {
        for _ in 0..connections {
            once(op);
        }
    }
    let report = Report {
        connections,
        resident_open_mib,
        resident_end_mib: resident_mib(),
        footprint_end_mib: footprint_mib(),
        samples,
    };
    db.close().unwrap();
    report
}

// The process of one configuration. Run by `sqlite_cache_table`; alone it
// has no configuration and does nothing.
#[test]
#[ignore = "one configuration of sqlite_cache_table"]
fn sqlite_cache_one() {
    let Ok(one) = std::env::var(ONE) else { return };
    let (cache, mmap) = one.split_once(',').unwrap();
    let copy = PathBuf::from(std::env::var_os(COPY).unwrap());
    let report = measure(&copy, cache.parse().unwrap(), mmap.parse().unwrap());
    println!("\n{REPORT}{}", weaver_json::to_string(&report).unwrap());
}

fn quantile(sorted: &[f64], share: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * share).round() as usize]
}

fn mib(value: Option<f64>) -> String {
    value.map_or("-".to_string(), |value| format!("{value:.0}"))
}

fn print_database(path: &Path) {
    let db = Database::open(path).unwrap();
    let pool = pool(&db);
    let tables = db
        .run_sql_blocking_read(async move {
            let failed = |error: sqlx::Error| StateError::Database(error.into());
            let names = sqlx::query("SELECT name FROM sqlite_schema WHERE type = 'table'")
                .fetch_all(&pool)
                .await
                .map_err(failed)?;
            let mut tables = Vec::new();
            for name in names {
                let name: String = name.get(0);
                let count = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM \"{name}\""
                )))
                .fetch_one(&pool)
                .await
                .map_err(failed)?;
                tables.push((name, count.get::<i64, _>(0)));
            }
            Ok(tables)
        })
        .unwrap();
    db.close().unwrap();
    let bytes = std::fs::metadata(path).unwrap().len();
    println!("database {:.0} MiB", bytes as f64 / 1024.0 / 1024.0);
    for (name, rows) in tables.into_iter().filter(|(_, rows)| *rows > 0) {
        println!("  {name} {rows}");
    }
}

#[test]
#[ignore = "a measurement over a seeded database file, run by name"]
fn sqlite_cache_table() {
    let path = PathBuf::from(std::env::var_os(PATH).expect("WEAVER_BENCH_SQLITE_PATH is not set"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    seed(&path);
    print_database(&path);
    let repeats = sizes(REPEATS, &[3])[0];
    let copy = path.with_extension("copy");
    let mut dropped = true;
    let mut merged = BTreeMap::<(u64, u64), BTreeMap<(Op, Phase), Vec<f64>>>::new();
    println!("cache mmap connections rss_open rss_end footprint_end (MiB)");
    for _ in 0..repeats {
        for &mmap in &sizes(MMAPS, &[16, 256]) {
            for &cache in &sizes(CACHES, &[2, 4, 8, 16, 32, 64]) {
                for suffix in ["", "-wal", "-shm"] {
                    let mut file = copy.clone().into_os_string();
                    file.push(suffix);
                    let _ = std::fs::remove_file(file);
                }
                std::fs::copy(&path, &copy).unwrap();
                let _ = command_line("sync", &[]);
                dropped &= std::fs::write("/proc/sys/vm/drop_caches", "3").is_ok();
                let out = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "persistence::sqlite_cache_bench::sqlite_cache_one",
                    ])
                    .args(["--ignored", "--nocapture", "--test-threads=1"])
                    .env(ONE, format!("{cache},{mmap}"))
                    .env(COPY, &copy)
                    .output()
                    .unwrap();
                let text = String::from_utf8_lossy(&out.stdout);
                let report = text
                    .lines()
                    .find_map(|line| line.strip_prefix(REPORT))
                    .unwrap_or_else(|| panic!("{text}\n{}", String::from_utf8_lossy(&out.stderr)));
                let report: Report = weaver_json::from_str(report).unwrap();
                println!(
                    "{cache} {mmap} {} {} {} {}",
                    report.connections,
                    mib(report.resident_open_mib),
                    mib(report.resident_end_mib),
                    mib(report.footprint_end_mib),
                );
                let into = merged.entry((mmap, cache)).or_default();
                for (op, phase, samples) in report.samples {
                    into.entry((op, phase)).or_default().extend(samples);
                }
            }
        }
    }
    let _ = std::fs::remove_file(&copy);
    println!("caches of the operating system dropped before each process: {dropped}");
    println!("median/p95 ms; one column per cache size in MiB");
    let millis = |seconds: f64| seconds * 1_000.0;
    for &mmap in &sizes(MMAPS, &[16, 256]) {
        for phase in [Phase::First, Phase::ColdCache, Phase::Quiet, Phase::Written] {
            print!("\nmmap {mmap} {phase:?}");
            for &cache in &sizes(CACHES, &[2, 4, 8, 16, 32, 64]) {
                print!(" | {cache}");
            }
            println!();
            for &op in STARTUP_READS.iter().chain(READS).chain(WRITES) {
                let mut line = format!("{op:?}");
                let mut any = false;
                for &cache in &sizes(CACHES, &[2, 4, 8, 16, 32, 64]) {
                    let Some(samples) = merged[&(mmap, cache)].get(&(op, phase)) else {
                        continue;
                    };
                    any = true;
                    let mut sorted = samples.clone();
                    sorted.sort_by(f64::total_cmp);
                    line.push_str(&format!(
                        " | {:.2}/{:.2}",
                        millis(quantile(&sorted, 0.5)),
                        millis(quantile(&sorted, 0.95))
                    ));
                }
                if any {
                    println!("{line}");
                }
            }
        }
    }
}
