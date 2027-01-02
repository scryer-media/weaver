// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod credentials;

use crate::history::queries::HistoryQueries;
use crate::jobs::graph_checkpoint::JobsGraphCheckpointInternalQueries;
use crate::jobs::outline_persistence::JobsOutlinePersistenceInternalQueries;
use crate::jobs::queries::JobsQueries;
use crate::jobs::repository::JobsRepositoryQueries;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
use crate::torrents::queries::TorrentsInternalQueries;
use std::collections::{HashMap, HashSet};
use std::path::Path;

use weaver_server_disk::store::Location;

use tracing::{error, info, warn};

use crate::Database;
use crate::history::HistoryFilter;
use crate::ingest;
use crate::jobs::FINISHED_JOBS_RUNTIME_CAP;
use crate::jobs::job_failure::JobFailure;
use crate::jobs::model::HistoryStatus;
use crate::runtime::load_holds_from_db;
use crate::{JobInfo, JobStatus, RestoreJobRequest, runtime_lanes_from_status_snapshot};

pub struct RecoveredServerState {
    pub initial_history: Vec<JobInfo>,
    pub to_restore: Vec<RestoreCandidate>,
    pub initial_holds: crate::jobs::HoldSet,
    // The jobs that crashed the daemon on its last run, each parked paused
    // as it installs.
    pub crashed: weaver_server_base::runtime::panic_trap::CrashMarks,
    // The torrents that crashed it, each kept paused, its job not restored,
    // until it is resumed.
    pub crashed_torrents: weaver_server_base::runtime::panic_trap::CrashMarks,
    // What recovery leaves until the server answers; `spawn` runs it once.
    pub after_boot: AfterBoot,
}

// The start-up housekeeping that nothing serving a request waits on: the
// rows jobs left in the active tables after their own row went, then the
// paths and the file index of torrents stored before there were any. The
// first looks only at jobs numbered below the first number this start hands
// out, so a job created while it runs is never one it removes rows of.
pub struct AfterBoot {
    db: Database,
    below: weaver_server_base::jobs::ids::JobId,
}

impl AfterBoot {
    /// Ended once the files of every torrent stored before are indexed.
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let db = self.db.clone();
            if let Err(error) = tokio::task::spawn_blocking(move || self.run()).await {
                warn!(%error, "start-up housekeeping ended early");
            }
            // The paths first: until they are whole, a removal leaves every
            // file.
            index_torrent_paths(db.clone()).await;
            index_torrent_files(db).await;
        })
    }

    pub(crate) fn run(self) -> Option<crate::jobs::repository::OrphanActiveStateCounts> {
        let started = std::time::Instant::now();
        match self.db.prune_orphan_active_state(self.below) {
            Ok(counts) => {
                info!(
                    active_file_progress = counts.active_file_progress,
                    active_files = counts.active_files,
                    active_file_identities = counts.active_file_identities,
                    active_extracted = counts.active_extracted,
                    active_detected_archives = counts.active_detected_archives,
                    graph_checkpoint = counts.graph_checkpoint,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "removed orphaned active-state rows after start-up"
                );
                Some(counts)
            }
            Err(error) => {
                warn!(
                    error = %error,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "failed to remove orphaned active-state rows after start-up; the next start tries again"
                );
                None
            }
        }
    }
}

// Fills in the path rows of the torrents stored before them, as
// `index_torrent_files` fills in the file index.
pub async fn index_torrent_paths(db: Database) {
    use crate::torrents::file_paths::{FilePathsBackfill, TorrentFilePathsQueries};
    let started = std::time::Instant::now();
    // Deletes of history that waited for this go on.
    let waiting = db.history_delete_wake.clone();
    let mut pass: Option<FilePathsBackfill> = None;
    loop {
        let db = db.clone();
        let batch = tokio::task::spawn_blocking(move || {
            let mut pass = match pass {
                Some(pass) => pass,
                None => match db.file_paths_backfill()? {
                    Some(pass) => pass,
                    None => return Ok(None),
                },
            };
            let more = db.index_stored_paths(&mut pass)?;
            Ok::<_, crate::StateError>(Some((pass, more)))
        })
        .await;
        match batch {
            Ok(Ok(Some((next, true)))) => pass = Some(next),
            Ok(Ok(Some((ended, false)))) => {
                if ended.indexed + ended.unreadable > 0 {
                    info!(
                        indexed = ended.indexed,
                        unreadable = ended.unreadable,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "indexed the paths of torrents stored before"
                    );
                }
                waiting.notify_one();
                return;
            }
            Ok(Ok(None)) => return,
            Ok(Err(error)) => {
                warn!(%error, "could not index stored torrents' paths; the next start goes on with it");
                return;
            }
            Err(error) => {
                warn!(%error, "indexing stored torrents' paths ended early; the next start goes on with it");
                return;
            }
        }
    }
}

// How long the pass of the file index waits to go on after a batch failed, by
// how often one did: the last of them each time after.
const FILE_INDEX_WAITS_SECS: [u64; 4] = [15 * 60, 60 * 60, 6 * 60 * 60, 24 * 60 * 60];

// Fills in the file index of the torrents stored before it, and what their
// names are compared by, one batch at a time on a blocking thread: a shutdown
// waits for one batch at most, and the next start goes on from what the last
// one committed. It ends once every
// torrent whose metainfo opens and reads has its files in it: a batch that
// fails is made again, for a cross-seed that finds nothing alike waits for
// that. A start after the index is whole makes one read and ends.
pub(crate) async fn index_torrent_files(db: Database) {
    use crate::torrents::file_index::{FileIndexBackfill, TorrentFileIndexQueries};
    let started = std::time::Instant::now();
    let mut pass: Option<FileIndexBackfill> = None;
    let mut waits = FILE_INDEX_WAITS_SECS.into_iter();
    loop {
        let db = db.clone();
        let batch = tokio::task::spawn_blocking(move || {
            let mut pass = match pass {
                Some(pass) => pass,
                None => match db.file_index_backfill()? {
                    Some(pass) => pass,
                    None => return Ok(None),
                },
            };
            let more = db.index_stored_files(&mut pass)?;
            Ok::<_, crate::StateError>(Some((pass, more)))
        })
        .await;
        match batch {
            Ok(Ok(Some((next, true)))) => {
                pass = Some(next);
                continue;
            }
            Ok(Ok(Some((ended, false)))) => {
                if ended.indexed + ended.unreadable + ended.sealed > 0 {
                    info!(
                        indexed = ended.indexed,
                        unreadable = ended.unreadable,
                        sealed = ended.sealed,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "indexed the files of torrents stored before"
                    );
                }
                return;
            }
            Ok(Ok(None)) => return,
            Ok(Err(error)) => {
                warn!(%error, "could not index stored torrents' files yet");
            }
            Err(error) => {
                warn!(%error, "a batch of stored torrents' files was not indexed to its end");
            }
        }
        // From where the last batch that was kept got to.
        pass = None;
        let [.., longest] = FILE_INDEX_WAITS_SECS;
        let wait = waits.next().unwrap_or(longest);
        tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
    }
}

// A job's files as a job waiting its turn holds them, with the summaries of
// its article lists: from its stored outline when it has one, else from one
// streamed read of its stored NZB, which keeps no article list and writes the
// outline it read, so the job's next read needs no NZB. A read that fails is
// the outer error; a missing or unreadable NZB is the inner one.
pub fn read_stored_files(
    db: &Database,
    job_id: weaver_server_base::jobs::ids::JobId,
    recovered: &crate::RecoveredJob,
    outline: Option<ingest::outline::NzbOutline>,
) -> Result<
    Result<(crate::JobSpec, crate::jobs::model::FileSummaries), ingest::PersistedNzbError>,
    crate::StateError,
> {
    let spec = |outline: &ingest::outline::NzbOutline| {
        outline.spec(
            &recovered.nzb_path,
            recovered.category.clone(),
            recovered.metadata.clone(),
        )
    };
    if let Some(outline) = outline {
        return Ok(Ok(spec(&outline)));
    }
    let missing = || {
        ingest::PersistedNzbError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            NzbMissing(job_id),
        ))
    };
    let read = db
        .load_active_job_persisted_nzb(job_id)?
        .and_then(|(_, nzb_zstd)| nzb_zstd)
        .filter(|nzb_zstd| !nzb_zstd.is_empty())
        .ok_or_else(missing)
        .and_then(|nzb_zstd| {
            db.nzb_parsed();
            ingest::outline::read_stored_outline(&nzb_zstd, &recovered.nzb_path)
        });
    let read = match read {
        Ok(read) => read,
        Err(error) => return Ok(Err(error)),
    };
    if let Err(error) = db.write_job_outline(job_id, &read.outline) {
        warn!(job_id = job_id.0, %error, "could not store the job's NZB outline; its next read parses the NZB again");
    }
    Ok(Ok(spec(&read.outline)))
}

// The job a restart restores before its outline is read: its row's name for
// it, and no file. Its install reads its stored NZB, once, and stores the
// outline it reads.
fn unread_spec(recovered: &crate::RecoveredJob) -> crate::JobSpec {
    let stem = recovered
        .nzb_path
        .file_stem()
        .and_then(|stem| stem.to_str());
    crate::JobSpec {
        name: ingest::renamed_title(&recovered.metadata)
            .map(str::to_string)
            .unwrap_or_else(|| ingest::derive_release_name(stem, None)),
        password: None,
        files: Vec::new(),
        total_bytes: 0,
        category: recovered.category.clone(),
        metadata: recovered.metadata.as_slice().into(),
    }
}

// A persisted password override on top of the NZB-derived password ('' =
// explicitly none).
pub fn apply_password_override(spec: &mut crate::JobSpec, password_override: Option<&str>) {
    match password_override {
        None => {}
        Some("") => spec.password = None,
        Some(password) => spec.password = Some(password.to_string()),
    }
}

// The restore of a job from its active row and the files of its stored NZB.
pub fn restore_request(
    job_id: weaver_server_base::jobs::ids::JobId,
    recovered: crate::RecoveredJob,
    mut spec: crate::JobSpec,
    summaries: crate::jobs::model::FileSummaries,
) -> RestoreJobRequest {
    let runtime = crate::jobs::control::StoredRuntimeValues::of(&recovered);
    apply_password_override(&mut spec, recovered.password_override.as_deref());
    let status = recovered.status.job_status(recovered.failure());
    let paused_resume_status = recovered
        .paused_resume_status
        .as_ref()
        .map(|status| status.job_status(None));
    RestoreJobRequest {
        job_id,
        job_hash: recovered.nzb_hash,
        spec,
        detected_archives: recovered.detected_archives,
        file_identities: recovered.file_identities,
        status,
        download_state: recovered.download_state.known(),
        post_state: recovered.post_state.known(),
        run_state: recovered.run_state.known(),
        queued_repair_at_epoch_ms: recovered.queued_repair_at_epoch_ms,
        queued_extract_at_epoch_ms: recovered.queued_extract_at_epoch_ms,
        paused_resume_status,
        paused_resume_download_state: recovered.paused_resume_download_state.known(),
        paused_resume_post_state: recovered.paused_resume_post_state.known(),
        working_dir: recovered.output_dir,
        restart: Some(crate::RestartRead {
            runtime,
            summaries,
            created_at_epoch_ms: recovered.created_at as f64 * 1000.0,
            outline_pending: false,
            on_disk: false,
        }),
    }
}

pub struct RestoreCandidate {
    pub job_id: weaver_server_base::jobs::ids::JobId,
    // Manual queue-order position persisted at reorder time; `None` sorts by
    // job id (creation order).
    pub queue_position: Option<i64>,
    pub request: RestoreJobRequest,
}

pub async fn recover_server_state(
    db: &Database,
    data_dir: &Path,
    intermediate_dir: &Location,
) -> Result<RecoveredServerState, Box<dyn std::error::Error>> {
    recover_server_state_with(
        db,
        data_dir,
        intermediate_dir,
        crate::torrents::TorrentAvailability::AVAILABLE,
    )
    .await
}

/// [`recover_server_state`] for a server whose torrents are as `torrents`
/// says. Unavailable, the stored torrents are left as they are: a removal a
/// stop cut short is not finished, so none of its files or rows goes, and
/// their folders are still kept as theirs.
pub async fn recover_server_state_with(
    db: &Database,
    data_dir: &Path,
    intermediate_dir: &Location,
    torrents: crate::torrents::TorrentAvailability,
) -> Result<RecoveredServerState, Box<dyn std::error::Error>> {
    let torrents_available = torrents.available();
    // One-time migration: convert binary journal to SQLite if it exists.
    let journal_path = data_dir.join(".weaver-journal");
    match db.migrate_from_journal(&journal_path) {
        Ok(true) => info!("migrated journal to SQLite"),
        Ok(false) => {}
        Err(e) => error!(error = %e, "journal migration failed"),
    }

    // Recover active jobs from SQLite.
    let max_id = db.max_job_id_all().unwrap_or(0);
    if max_id > 0 {
        info!(max_id, "recovered max job ID");
    }
    let next_job_id = db
        .initialize_next_job_id_counter()
        .unwrap_or_else(|_| (max_id + 1).max(10_000));
    crate::ingest::init_job_counter(next_job_id);

    // Each job's rows alone: its file rows are read as it installs.
    let active_jobs = db.load_active_job_rows()?;
    let mut referenced_intermediate_dirs: HashSet<Location> = active_jobs
        .values()
        .filter(|recovered| recovered.output_dir.lies_in(intermediate_dir))
        .map(|recovered| recovered.output_dir.clone())
        .collect();
    // A live job's row may name its destination, not the working directory
    // it is moving out of or that holds what its move left: a directory
    // carrying a live job's marker is that job's all the same.
    let mut live_jobs: HashSet<weaver_server_base::jobs::ids::JobId> =
        active_jobs.keys().copied().collect();

    // Split recovered jobs into finished (history) vs in-progress (to restore).
    let mut initial_history = Vec::new();
    let mut to_restore = Vec::new();

    // A row whose status is over is finished, and is archived with its history
    // status.
    let mut finished = Vec::new();
    let mut in_progress = Vec::new();
    for (job_id, recovered) in active_jobs {
        match recovered.status.ended() {
            Some(history_status) => finished.push((job_id, recovered, history_status)),
            None => in_progress.push((job_id, recovered)),
        }
    }

    for (job_id, recovered, history_status) in finished {
        let name = recovered
            .nzb_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("Unknown")
            .to_string();
        let status = history_status.job_status(recovered.failure());
        let (download_state, post_state, run_state) = runtime_lanes_from_status_snapshot(&status);
        archive_unfinished_terminal_job(db, job_id, &recovered, &name, history_status, &status);
        initial_history.push(JobInfo {
            send_wait: None,
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id,
            job_hash: Some(recovered.nzb_hash),
            name,
            failure_cause: failure_of(&status).map(JobFailure::code),
            error: failure_of(&status).map(ToString::to_string),
            download_wait_reason: None,
            download_retry_at_epoch_ms: None,
            status,
            download_state,
            finalizing_download: false,
            fetching_repair_data: false,
            post_state,
            run_state,
            progress: 1.0,
            total_bytes: 0,
            downloaded_bytes: 0,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            phase_progress: Vec::new(),
            failed_bytes: 0,
            health: 1000,
            critical_health: None,
            feed_stop: None,
            terminal_discards: Vec::new(),
            total_files: 0,
            completed_files: 0,
            remaining_par_files: 0,
            file_remaining_bytes: Vec::new(),
            file_parked_bytes: Vec::new(),
            remaining_bytes: 0,
            wanted_bytes: 0,
            password: None,
            category: recovered.category,
            metadata: recovered.metadata.into(),
            output_dir: Some(recovered.output_dir.to_string()),
            // Recovered from the active-job snapshot, which carries no
            // attribution: the ledger lives with the finished job's
            // history row.
            server_attribution: Vec::new(),
            disk_need_bytes: None,
            disk_free_bytes: None,
            created_at_epoch_ms: recovered.created_at as f64 * 1000.0,
        });
    }

    // In-progress jobs: each is rebuilt from its stored NZB outline, read
    // for every job in two queries, and no stored NZB is read before the
    // server answers. A job with no outline yet, one admitted before
    // outlines were stored, restores under its row's name with no file, and
    // its install reads its stored NZB once, off the pipeline thread, and
    // stores the outline it reads; a stored NZB that is missing or does not
    // parse fails the job there, which archives it and lets its slot go. A
    // read that fails stops the start, as the read of every row did.
    // A job's work that panicked would panic again as the job is restored,
    // so the markers the panic left are read before any job is.
    // A torrent a removal left retiring, its history not yet written as
    // the last run stopped, finishes its removal now: the files it asked to
    // go are deleted, by the rules a live removal keeps, and it is archived
    // as a terminal NZB job's row is above: it does not come back.
    // One that cannot be written, or all of them when they do not read,
    // stays retiring: never live, its folders kept, finished and written by
    // the torrent service through the kept archives.
    let finishing = if torrents_available {
        let (db, work) = (db.clone(), intermediate_dir.clone());
        // Where the complete folder is unless a setting names it.
        let complete = Location::local(data_dir.join("complete"));
        tokio::task::spawn_blocking(move || {
            let roots = crate::torrents::protected::Roots {
                complete: &complete,
                work: &work,
            };
            crate::torrents::service::finish_retiring(&db, roots)
        })
        .await
    } else {
        // Torrents are unavailable: every stored torrent stays as it is.
        Ok(Ok(Vec::new()))
    };
    match finishing {
        Ok(Ok(rows)) => {
            let archived = db.archive_retiring_torrents(rows);
            if !archived.written.is_empty() {
                info!(
                    job_ids = ?archived.written.iter().map(|job_id| job_id.0).collect::<Vec<_>>(),
                    "archived torrents removed before their history could be written"
                );
            }
        }
        Ok(Err(error)) => {
            warn!(
                error = %error,
                "could not read the torrents a removal left retiring; they stay retiring and are retried"
            );
        }
        Err(error) => {
            warn!(
                error = %error,
                "could not finish the torrents a removal left retiring; they stay retiring and are retried"
            );
        }
    }
    // The torrents come back too, each with its own job; those still
    // retiring do not.
    let (torrents, retiring) = db.torrent_rows()?;
    let torrents: HashSet<weaver_server_base::jobs::ids::JobId> = torrents.into_iter().collect();
    // A torrent's unpacking directory carries its marker as a job's does:
    // it is live while the torrent's row is, retiring or not, read after
    // the archive whatever it came to.
    live_jobs.extend(torrents.iter().copied());
    live_jobs.extend(retiring);
    let restoring: HashSet<weaver_server_base::jobs::ids::JobId> =
        in_progress.iter().map(|(job_id, _)| *job_id).collect();
    let mut crashed = weaver_server_base::runtime::panic_trap::boot_marks(data_dir, |job| {
        restoring.contains(&job) || torrents.contains(&job)
    });
    let crashed_torrents = crashed.split_off(|job| torrents.contains(&job));

    // The checkpoints say which jobs have bytes on disk, in one read.
    let (mut outlines, on_disk) = if in_progress.is_empty() {
        (HashMap::new(), HashSet::new())
    } else {
        (
            db.load_job_outlines(None)?,
            db.jobs_with_graph_checkpoint()?,
        )
    };
    let mut unread = 0usize;
    for (job_id, recovered) in in_progress {
        let queue_position = recovered.queue_position;
        let mut request = match outlines.remove(&job_id) {
            Some(outline) => {
                let (spec, summaries) = outline.spec(
                    &recovered.nzb_path,
                    recovered.category.clone(),
                    recovered.metadata.clone(),
                );
                restore_request(job_id, recovered, spec, summaries)
            }
            None => {
                unread += 1;
                let spec = unread_spec(&recovered);
                let mut request = restore_request(
                    job_id,
                    recovered,
                    spec,
                    crate::jobs::model::FileSummaries::default(),
                );
                if let Some(read) = request.restart.as_mut() {
                    read.outline_pending = true;
                }
                request
            }
        };
        if let Some(read) = request.restart.as_mut() {
            read.on_disk = on_disk.contains(&job_id);
        }
        to_restore.push(RestoreCandidate {
            job_id,
            queue_position,
            request,
        });
    }
    if unread > 0 {
        info!(
            jobs = unread,
            "jobs with no stored NZB outline read their NZB as they install"
        );
    }

    // Also load archived job history from SQLite so the UI can show completed/failed jobs.
    match db.list_job_history(&HistoryFilter {
        limit: Some(FINISHED_JOBS_RUNTIME_CAP as u32),
        attributes: true,
        ..HistoryFilter::default()
    }) {
        Ok(history_rows) => {
            // The jobs already held, built once: a job recovered from its
            // active row is not listed again from its history row.
            let mut held: HashSet<weaver_server_base::jobs::ids::JobId> =
                initial_history.iter().map(|job| job.job_id).collect();
            for row in history_rows {
                if let Some(output_dir) = row.output_dir.as_ref() {
                    let output_dir = Location::from_text(output_dir);
                    if output_dir.lies_in(intermediate_dir) {
                        referenced_intermediate_dirs.insert(output_dir);
                    }
                }
                let job_id = weaver_server_base::jobs::ids::JobId(row.job_id);
                // Skip if we already have this job from active_jobs recovery.
                if !held.insert(job_id) {
                    continue;
                }
                let failure_cause = row.failure_code();
                let status = row.status.job_status(row.kept_failure());
                let history_error = failure_of(&status).map(ToString::to_string);
                let (download_state, post_state, run_state) =
                    runtime_lanes_from_status_snapshot(&status);
                initial_history.push(JobInfo {
                    send_wait: None,
                    output_share: row.output_share,
                    failure: row.failure,
                    protocol: row.protocol,
                    job_id,
                    job_hash: row.job_hash.as_ref().and_then(|value| {
                        (value.len() == 32).then(|| {
                            let mut hash = [0u8; 32];
                            hash.copy_from_slice(value);
                            hash
                        })
                    }),
                    name: row.name,
                    failure_cause,
                    error: history_error,
                    download_wait_reason: None,
                    download_retry_at_epoch_ms: None,
                    status,
                    download_state,
                    finalizing_download: false,
                    fetching_repair_data: false,
                    post_state,
                    run_state,
                    progress: 1.0,
                    total_bytes: row.total_bytes,
                    downloaded_bytes: row.downloaded_bytes,
                    optional_recovery_bytes: row.optional_recovery_bytes,
                    optional_recovery_downloaded_bytes: row.optional_recovery_downloaded_bytes,
                    phase_progress: Vec::new(),
                    failed_bytes: row.failed_bytes,
                    health: row.health,
                    critical_health: None,
                    feed_stop: None,
                    terminal_discards: Vec::new(),
                    total_files: 0,
                    completed_files: 0,
                    remaining_par_files: 0,
                    file_remaining_bytes: Vec::new(),
                    file_parked_bytes: Vec::new(),
                    remaining_bytes: 0,
                    wanted_bytes: 0,
                    password: None,
                    category: row.category,
                    metadata: row.metadata,
                    output_dir: row.output_dir,
                    server_attribution: crate::jobs::server_attribution::contributions_from_storage(
                        row.server_attribution.as_deref(),
                    ),
                    disk_need_bytes: None,
                    disk_free_bytes: None,
                    created_at_epoch_ms: row.created_at as f64 * 1000.0,
                });
            }
        }
        Err(e) => {
            warn!(error = %e, "failed to load job history from database");
        }
    }
    initial_history.truncate(FINISHED_JOBS_RUNTIME_CAP);

    // Off the runtime: it reads and removes folders, over the network when
    // the root is a share's.
    let swept = {
        let (db, root) = (db.clone(), intermediate_dir.clone());
        tokio::task::spawn_blocking(move || {
            cleanup_unlisted_intermediate_dirs(
                &root,
                &referenced_intermediate_dirs,
                &live_jobs,
                |unclaimed| history_kept_dirs(&db, unclaimed).map_err(std::io::Error::other),
            )
        })
        .await
        .unwrap_or_else(|stopped| Err(std::io::Error::other(stopped)))
    };
    match swept {
        Ok(removed) if removed > 0 => {
            info!(
                removed,
                intermediate_dir = %intermediate_dir,
                "removed unreferenced intermediate directories"
            );
        }
        Ok(_) => {}
        Err(error) => {
            warn!(
                error = %error,
                intermediate_dir = %intermediate_dir,
                "failed to cleanup unreferenced intermediate directories"
            );
        }
    }

    if !initial_history.is_empty() {
        info!(
            count = initial_history.len(),
            "recovered finished jobs for history"
        );
    }
    if !to_restore.is_empty() {
        info!(count = to_restore.len(), "recovering in-progress jobs");
    }
    // Restore in the user's manual queue order (falling back to creation
    // order) so the rebuilt job_order matches what they arranged. This also
    // makes restore order deterministic; it previously followed HashMap
    // iteration.
    to_restore.sort_by_key(|candidate| {
        (
            candidate
                .queue_position
                .unwrap_or(candidate.job_id.0 as i64),
            candidate.job_id.0,
        )
    });

    let initial_holds = load_holds_from_db(db).await?;

    Ok(RecoveredServerState {
        initial_history,
        to_restore,
        initial_holds,
        crashed,
        crashed_torrents,
        after_boot: AfterBoot {
            db: db.clone(),
            below: weaver_server_base::jobs::ids::JobId(next_job_id),
        },
    })
}

// Archives a job that stopped between its terminal status and its history row.
//
// A job reaches a terminal status through one queued write and moves into
// `job_history` through a second one behind it, so a process that stops in
// between leaves the job terminal in `active_jobs` and absent from history.
// That job is then invisible from both ends: the queue no longer holds it
// because it finished, and every public history lookup reads `job_history`,
// which has nothing. Recovery is the one place that still sees both halves, so
// it finishes the archive the process did not get to.
//
// The active row is all that survives, and it carries no byte counters, so the
// synthesized row states what is known and leaves the rest at the same zeros
// the recovered runtime entry already reports rather than inventing figures.
//
// One row that cannot be written never stops start-up: the failure is logged,
// the row stays active, and the next start tries it again.
fn archive_unfinished_terminal_job(
    db: &Database,
    job_id: weaver_server_base::jobs::ids::JobId,
    recovered: &crate::jobs::record::RecoveredJob,
    name: &str,
    history_status: HistoryStatus,
    status: &JobStatus,
) {
    if let Err(error) =
        try_archive_unfinished_terminal_job(db, job_id, recovered, name, history_status, status)
    {
        warn!(
            job_id = job_id.0,
            error = %error,
            "failed to archive a job during startup recovery; its row stays active until the next start"
        );
    }
}

// A job the store holds no NZB for.
#[derive(Debug, thiserror::Error)]
#[error("persisted NZB missing from database for job {}", .0.0)]
struct NzbMissing(crate::jobs::ids::JobId);

// The failure a job's status shows, when it shows one.
fn failure_of(status: &JobStatus) -> Option<&JobFailure> {
    match status {
        JobStatus::Failed { error } => Some(error),
        _ => None,
    }
}

fn try_archive_unfinished_terminal_job(
    db: &Database,
    job_id: weaver_server_base::jobs::ids::JobId,
    recovered: &crate::jobs::record::RecoveredJob,
    name: &str,
    history_status: HistoryStatus,
    status: &JobStatus,
) -> Result<(), crate::StateError> {
    // An archive is an upsert, so never run one over a row that already exists:
    // a real history row holds the figures this one cannot reconstruct.
    if db.get_job_history(job_id.0)?.is_some() {
        return db.delete_active_job(job_id);
    }

    // The row is archived with the status its active row stores; `status`,
    // the runtime's reading of it, gives only the failure.
    let failure = failure_of(status);
    let completed_at = (crate::jobs::epoch_ms_now() / 1_000.0) as i64;
    let row = crate::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: job_id.0,
        job_hash: Some(recovered.nzb_hash.to_vec()),
        name: name.to_string(),
        status: history_status,
        failure_cause: recovered
            .failure_cause
            .clone()
            .or_else(|| failure.map(|failure| failure.code().into())),
        error_message: failure.map(ToString::to_string),
        total_bytes: 0,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: recovered.category.clone(),
        output_dir: Some(recovered.output_dir.to_string()),
        // Filled in from the active row the archive is about to consume.
        nzb_path: None,
        created_at: recovered.created_at as i64,
        completed_at,
        metadata: recovered.metadata.as_slice().into(),
        server_attribution: None,
        archived_at: None,
    };
    db.archive_job(job_id, &row)?;
    info!(
        job_id = job_id.0,
        status = history_status.as_str(),
        "archived a job during startup recovery"
    );
    Ok(())
}

// A directory that still holds what it cannot give up stays for the next
// start, and the others go all the same.
#[cfg(test)]
fn cleanup_unreferenced_intermediate_dirs(
    intermediate_dir: &Location,
    referenced_dirs: &HashSet<Location>,
    live_jobs: &HashSet<weaver_server_base::jobs::ids::JobId>,
) -> Result<usize, std::io::Error> {
    cleanup_unlisted_intermediate_dirs(intermediate_dir, referenced_dirs, live_jobs, |_| {
        Ok(HashSet::new())
    })
}

// Which of the unclaimed directories their owners' history rows keep: one
// the row lists, and the working directory of a job whose final move failed
// with part of the delivery moved, which still holds the rest.
fn history_kept_dirs(
    db: &Database,
    unclaimed: &[(weaver_server_base::jobs::ids::JobId, Location)],
) -> Result<HashSet<Location>, crate::StateError> {
    let mut kept = db.listed_history_dirs(unclaimed)?;
    let owners: Vec<_> = unclaimed.iter().map(|(owner, _)| *owner).collect();
    let short = db.jobs_with_files_left(&owners)?;
    kept.extend(
        unclaimed
            .iter()
            .filter(|(owner, _)| short.contains(owner))
            .map(|(_, dir)| dir.clone()),
    );
    Ok(kept)
}

// As `cleanup_unreferenced_intermediate_dirs`, leaving too each unclaimed
// directory its owner's history row lists (`listed`, asked once for every
// unclaimed directory): a torrent's kept unpacking folder, which its row
// records as an NZB job's row records the working folder it kept, and which
// an archive of that row takes.
fn cleanup_unlisted_intermediate_dirs(
    intermediate_dir: &Location,
    referenced_dirs: &HashSet<Location>,
    live_jobs: &HashSet<weaver_server_base::jobs::ids::JobId>,
    listed: impl FnOnce(
        &[(weaver_server_base::jobs::ids::JobId, Location)],
    ) -> Result<HashSet<Location>, std::io::Error>,
) -> Result<usize, std::io::Error> {
    use crate::jobs::working_dir::{remove_unclaimed_working_dir, unclaimed_working_dirs};
    let unclaimed = unclaimed_working_dirs(intermediate_dir, |owner, path| {
        live_jobs.contains(&owner) || referenced_dirs.contains(path)
    })?;
    let listed = listed(&unclaimed)?;
    Ok(unclaimed
        .iter()
        .filter(|(_, path)| !listed.contains(path))
        .filter(|(owner, path)| remove_unclaimed_working_dir(intermediate_dir, path, *owner))
        .count())
}

#[cfg(test)]
mod tests {
    use super::recover_server_state;
    use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
    use crate::history::queries::HistoryQueries;
    use crate::jobs::job_failure::{JobFailure, JobFailureCode};
    use crate::jobs::model::{ActiveStatus, DownloadState, HistoryStatus, PostState, RunState};
    use crate::jobs::outline_persistence::JobsOutlinePersistenceInternalQueries;
    use crate::jobs::persistence::JobsPersistenceInternalQueries;
    use crate::jobs::persistence::JobsPersistenceQueries;
    use crate::jobs::queries::JobsInternalQueries;
    use crate::jobs::queries::JobsQueries;
    use std::path::PathBuf;
    use weaver_server_disk::store::Location;

    use tempfile::TempDir;

    use crate::StateError;
    use crate::jobs::working_dir::working_dir_marker_path;
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use crate::{ActiveJob, Database, JobHistoryRow, JobId};

    fn sample_active_job(id: u64, nzb_path: PathBuf, output_dir: PathBuf) -> ActiveJob {
        ActiveJob {
            job_id: JobId(id),
            nzb_hash: [0xAA; 32],
            nzb_path,
            nzb_zstd: sample_nzb_zstd(),
            output_dir: Location::local(output_dir),
            created_at: 1_700_000_000 + id,
            category: None,
            metadata: vec![],
            status: crate::jobs::model::ActiveStatus::Queued,
            download_state: crate::jobs::model::DownloadState::Queued,
            post_state: crate::jobs::model::PostState::Idle,
            run_state: crate::jobs::model::RunState::Active,
            paused_resume_status: None,
            paused_resume_download_state: None,
            paused_resume_post_state: None,
            password_override: None,
            supplied_password_candidates: Vec::new(),
        }
    }

    fn sample_nzb_bytes() -> Vec<u8> {
        br#"<?xml version="1.0" encoding="UTF-8"?>
        <nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
          <file poster="poster" date="1700000000" subject="sample">
            <groups><group>alt.binaries.test</group></groups>
            <segments>
              <segment bytes="10" number="1">abc@test</segment>
            </segments>
          </file>
        </nzb>"#
            .to_vec()
    }

    fn sample_nzb_zstd() -> Vec<u8> {
        crate::ingest::compress_nzb_bytes(&sample_nzb_bytes()).unwrap()
    }

    fn count_rows(db: &Database, table: &str, job_id: u64) -> i64 {
        let datastore = db.datastore();
        let sql = format!("SELECT COUNT(*) FROM {table} WHERE job_id = {{}}");
        db.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &sql,
                &[SqlArg::I64(job_id as i64)],
            )
            .await?
            .ok_or_else(|| StateError::Database(sqlx::Error::RowNotFound.into()))?;
            row.i64_at(0)
        })
        .unwrap()
    }

    fn execute_sql(db: &Database, sql: &'static str, args: Vec<SqlArg>) {
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::execute(datastore.write_exec(), sql, &args).await?;
            Ok(())
        })
        .unwrap();
    }

    // A start reads the crash markers before it restores a job: one for a
    // job it restores waits for that job's install, one for a job that is
    // gone and one outside any job are logged and removed.
    #[tokio::test]
    async fn recovery_keeps_only_the_crash_markers_of_jobs_it_restores() {
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        let nzb_path = temp.path().join("job-1.nzb");
        db.create_active_job(&sample_active_job(1, nzb_path, temp.path().join("job-1")))
            .unwrap();
        let trap = weaver_server_base::runtime::panic_trap::Trap::new(temp.path(), "test");
        let restored = trap.write(Some(JobId(1)), "in its work", None).unwrap();
        let gone = trap.write(Some(JobId(9)), "long gone", None).unwrap();
        let daemon = trap.write(None, "outside", None).unwrap();

        let mut recovered = recover_server_state(
            &db,
            temp.path(),
            &Location::local(temp.path().join("intermediate")),
        )
        .await
        .unwrap();

        assert_eq!(recovered.to_restore.len(), 1);
        assert!(restored.exists());
        assert!(!gone.exists());
        assert!(!daemon.exists());
        assert!(recovered.crashed.take(JobId(9)).is_none());
        let mark = recovered
            .crashed
            .take(JobId(1))
            .expect("the restored job's marker waits");
        assert_eq!(mark.reason(), "crashed the daemon: in its work");
        assert!(recovered.crashed.is_empty());
    }

    // A job with no stored outline restores before its NZB is read, under
    // its row's name and holding no file, keeping its slot. An unreadable
    // NZB is found as it installs, which reads the NZB once and fails the
    // job with the reason the start once archived it with.
    #[tokio::test]
    async fn recovery_reads_no_nzb_and_an_unreadable_one_is_found_at_install() {
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        for (id, bytes) in [(1, Vec::new()), (2, vec![1, 2, 3])] {
            let mut job = sample_active_job(
                id,
                temp.path().join(format!("job-{id}.nzb")),
                temp.path().join(format!("job-{id}")),
            );
            job.nzb_zstd = bytes;
            db.create_active_job(&job).unwrap();
            db.set_nzb_admitted(JobId(id), true).unwrap();
        }
        let recovered = recover_server_state(
            &db,
            temp.path(),
            &Location::local(temp.path().join("intermediate")),
        )
        .await
        .unwrap();
        assert_eq!(db.nzb_parses(), 0);
        assert!(recovered.initial_history.is_empty());
        assert_eq!(recovered.to_restore.len(), 2);
        for candidate in &recovered.to_restore {
            let request = &candidate.request;
            assert_eq!(request.spec.name, format!("job-{}", candidate.job_id.0));
            assert!(request.spec.files.is_empty());
            assert!(request.restart.as_ref().unwrap().outline_pending);
            let row = db.load_active_job_row(candidate.job_id).unwrap().unwrap();
            let read = super::read_stored_files(&db, candidate.job_id, &row, None).unwrap();
            assert!(read.is_err(), "job {}", candidate.job_id.0);
        }
        // Only the job with stored bytes parsed them, once.
        assert_eq!(db.nzb_parses(), 1);
        assert_eq!(db.load_nzb_admissions().unwrap().len(), 2);
        assert_eq!(db.load_active_jobs().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn recovery_archive_failure_keeps_starting_and_retries_next_start() {
        {
            let temp = TempDir::new().unwrap();
            let db = Database::open_in_memory().unwrap();
            let mut job =
                sample_active_job(1, temp.path().join("job.nzb"), temp.path().join("job"));
            job.status = crate::jobs::model::ActiveStatus::Complete;
            db.create_active_job(&job).unwrap();
            db.set_nzb_admitted(JobId(1), true).unwrap();
            execute_sql(
                &db,
                "CREATE TRIGGER reject_recovery_history BEFORE INSERT ON job_history
                 BEGIN SELECT RAISE(ABORT, 'injected archive failure'); END",
                vec![],
            );
            recover_server_state(
                &db,
                temp.path(),
                &Location::local(temp.path().join("intermediate")),
            )
            .await
            .unwrap();
            // The finished row stays, but holds no download slot.
            assert!(!db.load_nzb_admissions().unwrap().contains(&JobId(1)));
            assert!(db.load_active_jobs().unwrap().contains_key(&JobId(1)));
            assert!(db.get_job_history(1).unwrap().is_none());
            execute_sql(&db, "DROP TRIGGER reject_recovery_history", vec![]);
            recover_server_state(
                &db,
                temp.path(),
                &Location::local(temp.path().join("intermediate")),
            )
            .await
            .unwrap();
            assert!(db.load_nzb_admissions().unwrap().is_empty());
            assert!(db.get_job_history(1).unwrap().is_some());
        }
    }

    // A finished job whose move left a consumed input keeps its working
    // directory marked; the next start takes it, and never a directory a live
    // job's marker names, whatever the live job's row points at.
    #[test]
    fn startup_cleanup_takes_a_finished_job_s_left_directory_and_keeps_a_live_one() {
        let temp = TempDir::new().unwrap();
        let intermediate_dir = temp.path().join("intermediate");
        let live = intermediate_dir.join("lantern live");
        let finished = intermediate_dir.join("lantern finished");
        for (dir, job_id) in [(&live, JobId(5)), (&finished, JobId(6))] {
            std::fs::create_dir_all(dir.join("lantern.vol00+01.par2")).unwrap();
            std::fs::write(dir.join("lantern.vol00+01.par2").join("held"), b"held").unwrap();
            crate::jobs::working_dir::mark_weaver_owned_working_dir(
                &Location::local(&intermediate_dir),
                &Location::local(dir),
                job_id,
            )
            .unwrap();
        }

        let removed = super::cleanup_unreferenced_intermediate_dirs(
            &Location::local(&intermediate_dir),
            &std::collections::HashSet::new(),
            &std::collections::HashSet::from([JobId(5)]),
        )
        .unwrap();

        assert_eq!(removed, 1);
        assert!(live.join("lantern.vol00+01.par2/held").exists());
        assert!(!finished.exists());
    }

    // A job whose final move failed with part of the delivery moved names the
    // folder that part is in: the working directory with the rest is the
    // only place it is, and a start leaves it. One of a job short for what
    // never came holds nothing of the delivery, and goes.
    #[test]
    fn startup_cleanup_leaves_what_a_failed_final_move_did_not_deliver() {
        let temp = TempDir::new().unwrap();
        let intermediate_dir = temp.path().join("intermediate");
        let db = Database::open_in_memory().unwrap();
        let mut dirs = Vec::new();
        for (id, status, cause) in [
            (6, HistoryStatus::Partial, Some(JobFailureCode::MoveFailed)),
            (
                7,
                HistoryStatus::Partial,
                Some(JobFailureCode::MissingArticles),
            ),
            (8, HistoryStatus::Complete, None),
        ] {
            let dir = intermediate_dir.join(format!("lantern {id}"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("shore.mkv"), b"left").unwrap();
            crate::jobs::working_dir::mark_weaver_owned_working_dir(
                &Location::local(&intermediate_dir),
                &Location::local(&dir),
                JobId(id),
            )
            .unwrap();
            db.insert_job_history(&JobHistoryRow {
                output_share: None,
                failure: None,
                protocol: crate::jobs::Protocol::Nzb,
                job_id: id,
                job_hash: None,
                name: format!("lantern {id}"),
                status,
                failure_cause: cause.map(Into::into),
                error_message: None,
                total_bytes: 10,
                downloaded_bytes: 10,
                optional_recovery_bytes: 0,
                optional_recovery_downloaded_bytes: 0,
                failed_bytes: 0,
                health: 1000,
                category: None,
                output_dir: Some(temp.path().join("complete").display().to_string()),
                nzb_path: None,
                created_at: 1_700_000_000,
                completed_at: 1_700_000_100,
                metadata: Default::default(),
                server_attribution: None,
                archived_at: None,
            })
            .unwrap();
            dirs.push(dir);
        }

        let removed = super::cleanup_unlisted_intermediate_dirs(
            &Location::local(&intermediate_dir),
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
            |unclaimed| super::history_kept_dirs(&db, unclaimed).map_err(std::io::Error::other),
        )
        .unwrap();

        assert_eq!(removed, 2);
        assert!(dirs[0].join("shore.mkv").exists());
        assert!(!dirs[1].exists() && !dirs[2].exists());
    }

    // A directory with neither a marker nor a row is never Weaver's to take,
    // nor one whose marker stopped matching it.
    #[test]
    fn startup_cleanup_leaves_unmarked_and_mismatched_directories() {
        let temp = TempDir::new().unwrap();
        let intermediate_dir = temp.path().join("intermediate");
        let unmarked = intermediate_dir.join("lantern unmarked");
        std::fs::create_dir_all(&unmarked).unwrap();
        std::fs::write(unmarked.join("user.mkv"), b"theirs").unwrap();
        let before_move = intermediate_dir.join("lantern before move");
        std::fs::create_dir_all(&before_move).unwrap();
        crate::jobs::working_dir::mark_weaver_owned_working_dir(
            &Location::local(&intermediate_dir),
            &Location::local(&before_move),
            JobId(7),
        )
        .unwrap();
        let moved = intermediate_dir.join("lantern moved");
        std::fs::rename(&before_move, &moved).unwrap();

        let removed = super::cleanup_unreferenced_intermediate_dirs(
            &Location::local(&intermediate_dir),
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
        )
        .unwrap();

        assert_eq!(removed, 0);
        assert!(unmarked.join("user.mkv").exists());
        assert!(moved.exists());
    }

    #[tokio::test]
    async fn recovery_cleans_orphan_active_rows_and_unreferenced_intermediate_dirs() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path().join("data");
        let intermediate_dir = temp.path().join("intermediate");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&intermediate_dir).unwrap();

        let db = Database::open_in_memory().unwrap();
        let active_output_dir = intermediate_dir.join("active-job");
        let history_output_dir = intermediate_dir.join("failed-history-job");
        let orphan_output_dir = intermediate_dir.join("orphan-job");
        let unrelated_output_dir = intermediate_dir.join("not-weaver-owned");
        std::fs::create_dir_all(&active_output_dir).unwrap();
        std::fs::create_dir_all(&history_output_dir).unwrap();
        std::fs::create_dir_all(&orphan_output_dir).unwrap();
        std::fs::create_dir_all(&unrelated_output_dir).unwrap();
        std::fs::write(
            working_dir_marker_path(&Location::local(&active_output_dir)),
            [],
        )
        .unwrap();
        std::fs::write(
            working_dir_marker_path(&Location::local(&history_output_dir)),
            [],
        )
        .unwrap();
        crate::jobs::working_dir::mark_weaver_owned_working_dir(
            &Location::local(&intermediate_dir),
            &Location::local(&orphan_output_dir),
            JobId(3),
        )
        .unwrap();

        let nzb_path = data_dir.join("active-job.nzb");
        std::fs::write(&nzb_path, sample_nzb_bytes()).unwrap();

        db.create_active_job(&sample_active_job(1, nzb_path, active_output_dir.clone()))
            .unwrap();
        db.complete_file(JobId(1), 0, "sample", &[0xBB; 16])
            .unwrap();

        execute_sql(
            &db,
            "INSERT INTO active_file_progress
             (job_id, file_index, coverage)
             VALUES ({}, 0, x'00')",
            vec![SqlArg::I64(100)],
        );

        db.insert_job_history(&JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 2,
            job_hash: None,
            name: "failed-history".to_string(),
            status: HistoryStatus::Failed,
            failure_cause: None,
            error_message: Some("boom".to_string()),
            total_bytes: 10,
            downloaded_bytes: 5,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 5,
            health: 100,
            category: None,
            output_dir: Some(history_output_dir.display().to_string()),
            nzb_path: None,
            created_at: 1_700_000_000,
            completed_at: 1_700_000_100,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        })
        .unwrap();

        let recovered = recover_server_state(&db, &data_dir, &Location::local(&intermediate_dir))
            .await
            .unwrap();

        assert!(active_output_dir.exists());
        assert!(history_output_dir.exists());
        assert!(!orphan_output_dir.exists());
        assert!(unrelated_output_dir.exists());
        assert_eq!(recovered.to_restore.len(), 1);

        // The orphaned rows are left for after the server answers, and that
        // pass, which runs once, removes them.
        assert_eq!(count_rows(&db, "active_file_progress", 100), 1);
        let counts = recovered.after_boot.run().expect("prune runs");
        assert_eq!(counts.active_file_progress, 1);
        assert_eq!(counts.total_removed(), 1);
        assert_eq!(count_rows(&db, "active_file_progress", 100), 0);
        assert_eq!(count_rows(&db, "active_files", 1), 1);
    }

    // A history retry reuses the job's id, which sits below the after-boot
    // prune's floor, so it can land before the prune reaches that id. The
    // retry clears what the earlier run left in the active tables itself.
    #[tokio::test]
    async fn a_retry_before_the_prune_starts_without_the_earlier_runs_rows() {
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        db.insert_job_history(&JobHistoryRow {
            output_share: None,
            failure: None,
            job_id: 2,
            protocol: Default::default(),
            job_hash: None,
            name: "job-2".into(),
            status: HistoryStatus::Failed,
            failure_cause: None,
            error_message: None,
            total_bytes: 10,
            downloaded_bytes: 0,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 10,
            health: 0,
            category: None,
            output_dir: None,
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        })
        .unwrap();
        execute_sql(
            &db,
            "INSERT INTO active_files (job_id, file_index, filename, md5)
             VALUES ({}, 0, 'stale', x'00112233445566778899aabbccddeeff')",
            vec![SqlArg::I64(2)],
        );
        execute_sql(
            &db,
            "INSERT INTO active_file_progress (job_id, file_index, coverage)
             VALUES ({}, 0, x'00')",
            vec![SqlArg::I64(2)],
        );
        let recovered = recover_server_state(
            &db,
            temp.path(),
            &Location::local(temp.path().join("intermediate")),
        )
        .await
        .unwrap();
        // The retry lands first: same id, new active row.
        let retry = sample_active_job(2, temp.path().join("job-2.nzb"), temp.path().join("job-2"));
        assert!(
            db.materialize_admission(&retry, &[], None, None, true)
                .unwrap()
        );
        assert_eq!(count_rows(&db, "active_files", 2), 0);
        assert_eq!(count_rows(&db, "active_file_progress", 2), 0);
        recovered.after_boot.run().expect("prune runs");
        assert_eq!(count_rows(&db, "active_jobs", 2), 1);
    }

    // Recovery reads a job's row and stored outline, never its file rows or
    // its NZB: those are read as the job installs. The queue's rows come back
    // whole and in order, with the names and sizes their NZBs give.
    #[tokio::test]
    async fn recovery_reads_no_file_rows() {
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        for id in 1..=3 {
            let mut job = sample_active_job(
                id,
                temp.path().join(format!("job-{id}.nzb")),
                temp.path().join(format!("job-{id}")),
            );
            if id == 2 {
                job.status = crate::jobs::model::ActiveStatus::Downloading;
                job.download_state = crate::jobs::model::DownloadState::Downloading;
            }
            db.create_active_job(&job).unwrap();
            let read =
                crate::ingest::outline::read_stored_outline(&job.nzb_zstd, &job.nzb_path).unwrap();
            db.write_job_outline(JobId(id), &read.outline).unwrap();
            db.save_file_identities(
                JobId(id),
                &[crate::jobs::ActiveFileIdentity {
                    file_index: 0,
                    source_filename: "sample".to_string(),
                    current_filename: "sample.renamed".to_string(),
                    canonical_filename: None,
                    classification: None,
                    classification_source: crate::jobs::FileIdentitySource::Declared,
                }],
            )
            .unwrap();
            db.complete_file(JobId(id), 0, "sample", &[0xBB; 16])
                .unwrap();
        }
        let recovered = recover_server_state(
            &db,
            temp.path(),
            &Location::local(temp.path().join("intermediate")),
        )
        .await
        .unwrap();
        assert_eq!(
            recovered
                .to_restore
                .iter()
                .map(|candidate| candidate.job_id)
                .collect::<Vec<_>>(),
            vec![JobId(1), JobId(2), JobId(3)]
        );
        for candidate in &recovered.to_restore {
            let request = &candidate.request;
            assert!(
                request.file_identities.is_empty(),
                "job {}",
                candidate.job_id.0
            );
            assert!(
                request.detected_archives.is_empty(),
                "job {}",
                candidate.job_id.0
            );
            assert_eq!(request.spec.name, format!("job-{}", candidate.job_id.0));
            assert_eq!(request.spec.files.len(), 1);
            assert_eq!(request.spec.total_bytes, 10);
        }
        // The rows are still there for the install to read.
        let stored = db.load_active_job(JobId(2)).unwrap().unwrap();
        assert_eq!(
            stored.file_identities[&0].current_filename,
            "sample.renamed"
        );
    }

    #[tokio::test]
    async fn recovery_restores_jobs_persisted_in_moving_status() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path().join("data");
        let intermediate_dir = temp.path().join("intermediate");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&intermediate_dir).unwrap();

        let db = Database::open_in_memory().unwrap();
        let output_dir = intermediate_dir.join("moving-job");
        std::fs::create_dir_all(&output_dir).unwrap();
        std::fs::write(working_dir_marker_path(&Location::local(&output_dir)), []).unwrap();

        let nzb_path = data_dir.join("moving-job.nzb");
        std::fs::write(&nzb_path, sample_nzb_bytes()).unwrap();

        db.create_active_job(&sample_active_job(7, nzb_path, output_dir))
            .unwrap();
        db.set_active_job_runtime(
            JobId(7),
            ActiveStatus::Moving,
            Some(DownloadState::Complete),
            Some(PostState::Finalizing),
            Some(RunState::Active),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();

        let recovered = recover_server_state(&db, &data_dir, &Location::local(&intermediate_dir))
            .await
            .unwrap();

        assert_eq!(recovered.to_restore.len(), 1);
        let request = &recovered.to_restore[0].request;
        assert_eq!(request.status, crate::JobStatus::Moving);
        assert_eq!(request.download_state, Some(crate::DownloadState::Complete));
        assert_eq!(request.post_state, Some(crate::PostState::Finalizing));
    }

    // Terminal status and history archival are two separate writes, so a
    // process can stop holding only the first. The job must not come back
    // invisible to every public surface.
    #[tokio::test]
    async fn recovery_archives_a_terminal_job_that_never_reached_history() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path().join("data");
        let intermediate_dir = temp.path().join("intermediate");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&intermediate_dir).unwrap();

        let db = Database::open_in_memory().unwrap();
        let output_dir = intermediate_dir.join("completed-job");
        std::fs::create_dir_all(&output_dir).unwrap();
        std::fs::write(working_dir_marker_path(&Location::local(&output_dir)), []).unwrap();
        let nzb_path = data_dir.join("completed-job.nzb");
        std::fs::write(&nzb_path, sample_nzb_bytes()).unwrap();

        db.create_active_job(&sample_active_job(11, nzb_path, output_dir.clone()))
            .unwrap();
        // Exactly the write the pipeline makes before it queues the archive.
        db.set_active_job_status(JobId(11), ActiveStatus::Complete, None)
            .unwrap();
        assert!(db.get_job_history(11).unwrap().is_none());

        let recovered = recover_server_state(&db, &data_dir, &Location::local(&intermediate_dir))
            .await
            .unwrap();

        let archived = db
            .get_job_history(11)
            .unwrap()
            .expect("recovery must archive a terminal job with no history row");
        assert_eq!(archived.status, crate::jobs::model::HistoryStatus::Complete);
        assert_eq!(archived.name, "completed-job");
        assert_eq!(archived.output_dir, Some(output_dir.display().to_string()));
        assert_eq!(archived.error_message, None);
        // The archive consumes the active row, so the gap cannot reappear on
        // the next startup.
        assert_eq!(count_rows(&db, "active_jobs", 11), 0);
        assert_eq!(recovered.to_restore.len(), 0);
        // Listed once: its history row does not list it again.
        assert_eq!(
            recovered
                .initial_history
                .iter()
                .filter(|job| job.job_id == JobId(11))
                .count(),
            1
        );
    }

    // A job whose active row a start finds finished is archived with the
    // status that row stores, and its duplicate identity moves to that
    // status's lifecycle: a cancelled one stays cancelled.
    #[tokio::test]
    async fn recovery_archives_each_finished_status_as_stored() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path().join("data");
        let intermediate_dir = temp.path().join("intermediate");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&intermediate_dir).unwrap();
        let db = Database::open_in_memory().unwrap();

        let cases = [
            (21, ActiveStatus::Complete, None, "succeeded"),
            (22, ActiveStatus::Partial, None, "failed"),
            (
                23,
                ActiveStatus::Failed,
                Some(JobFailure::disk_error("broken")),
                "failed",
            ),
            (
                24,
                ActiveStatus::Cancelled,
                Some(JobFailure::OperatorCancelled),
                "cancelled",
            ),
        ];
        for (id, status, failure, _) in cases.clone() {
            let output_dir = intermediate_dir.join(format!("job-{id}"));
            std::fs::create_dir_all(&output_dir).unwrap();
            let nzb_path = data_dir.join(format!("job-{id}.nzb"));
            std::fs::write(&nzb_path, sample_nzb_bytes()).unwrap();
            db.create_active_job(&sample_active_job(id, nzb_path, output_dir))
                .unwrap();
            execute_sql(
                &db,
                "INSERT INTO duplicate_job_snapshots \
                 (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at) \
                 VALUES ({}, 'active', 'name', 'admit', 'test', 0, 0)",
                vec![SqlArg::I64(id as i64)],
            );
            db.set_active_job_status(JobId(id), status, failure.as_ref())
                .unwrap();
        }

        recover_server_state(&db, &data_dir, &Location::local(&intermediate_dir))
            .await
            .unwrap();

        for (id, status, failure, lifecycle) in cases {
            let archived = db.get_job_history(id).unwrap().expect("archived");
            assert_eq!(archived.status.as_str(), status.as_str(), "job {id}");
            assert_eq!(archived.kept_failure(), failure, "job {id}");
            assert_eq!(count_rows(&db, "active_jobs", id), 0, "job {id}");
            let datastore = db.datastore();
            let stored = db
                .run_sql_blocking_read(async move {
                    SqlRuntime::fetch_optional(
                        datastore.read_exec(),
                        "SELECT lifecycle FROM duplicate_job_snapshots WHERE job_id = {}",
                        &[SqlArg::I64(id as i64)],
                    )
                    .await?
                    .expect("the snapshot")
                    .text("lifecycle")
                })
                .unwrap();
            assert_eq!(stored, lifecycle, "job {id}");
        }
    }

    // The archive is an upsert, so a job that already has a history row must
    // keep the figures that row carries.
    #[tokio::test]
    async fn recovery_keeps_an_existing_history_row_for_a_terminal_active_job() {
        let temp = TempDir::new().unwrap();
        let data_dir = temp.path().join("data");
        let intermediate_dir = temp.path().join("intermediate");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&intermediate_dir).unwrap();

        let db = Database::open_in_memory().unwrap();
        let output_dir = intermediate_dir.join("failed-job");
        std::fs::create_dir_all(&output_dir).unwrap();
        std::fs::write(working_dir_marker_path(&Location::local(&output_dir)), []).unwrap();
        let nzb_path = data_dir.join("failed-job.nzb");
        std::fs::write(&nzb_path, sample_nzb_bytes()).unwrap();

        db.create_active_job(&sample_active_job(12, nzb_path, output_dir))
            .unwrap();
        db.set_active_job_status(
            JobId(12),
            ActiveStatus::Failed,
            Some(&JobFailure::unclassified("boom")),
        )
        .unwrap();
        db.set_nzb_admitted(JobId(12), true).unwrap();
        db.insert_job_history(&JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 12,
            job_hash: None,
            name: "already-archived".to_string(),
            status: HistoryStatus::Failed,
            failure_cause: None,
            error_message: Some("boom".to_string()),
            total_bytes: 4096,
            downloaded_bytes: 2048,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 2048,
            health: 500,
            category: None,
            output_dir: None,
            nzb_path: None,
            created_at: 1_700_000_000,
            completed_at: 1_700_000_100,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        })
        .unwrap();

        recover_server_state(&db, &data_dir, &Location::local(&intermediate_dir))
            .await
            .unwrap();

        let kept = db.get_job_history(12).unwrap().expect("history row");
        assert!(db.load_nzb_admissions().unwrap().is_empty());
        assert!(db.load_active_jobs().unwrap().is_empty());
        assert_eq!(kept.name, "already-archived");
        assert_eq!(kept.total_bytes, 4096);
        assert_eq!(kept.downloaded_bytes, 2048);
        assert_eq!(kept.health, 500);
    }
}
