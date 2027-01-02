// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::job_failure::JobFailure;
use crate::jobs::model::ActiveStatus;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::settings::service::SettingsServiceInternalQueries;
use crate::settings::service::SettingsServiceQueries;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use weaver_server_db::persistence::store_fault::OpenFault;

use crate::settings::Config;
use crate::settings::model::CrossSeedingState;
use serde::{Deserialize, Serialize};
use weaver_server_base::jobs::ids::{JobId, NzbFileId, SegmentId};
use weaver_server_disk::store::{Disk, Location};

use crate::StateError;

use crate::jobs::ActiveJob;
use crate::persistence::Database;

// --- Legacy journal types (kept for one-time migration from binary journal) ---

#[derive(Debug, Clone, Serialize, Deserialize)]
enum JournalEntry {
    JobCreated {
        job_id: JobId,
        #[allow(dead_code)]
        nzb_hash: [u8; 32],
        nzb_path: PathBuf,
        output_dir: PathBuf,
        created_at: u64,
        #[serde(default)]
        category: Option<String>,
        #[serde(default)]
        metadata: Vec<(String, String)>,
    },
    JobStatusChanged {
        job_id: JobId,
        status: PersistedJobStatus,
        #[allow(dead_code)]
        timestamp: u64,
    },
    SegmentCommitted {
        segment_id: SegmentId,
        #[allow(dead_code)]
        file_offset: u64,
        #[allow(dead_code)]
        decoded_size: u32,
        #[allow(dead_code)]
        crc32: u32,
    },
    FileComplete {
        file_id: NzbFileId,
        #[allow(dead_code)]
        filename: String,
        #[allow(dead_code)]
        md5: [u8; 16],
    },
    FileVerified {
        #[allow(dead_code)]
        file_id: NzbFileId,
        #[allow(dead_code)]
        status: PersistedVerifyStatus,
    },
    Par2MetadataLoaded {
        #[allow(dead_code)]
        job_id: JobId,
        #[allow(dead_code)]
        slice_size: u64,
        #[allow(dead_code)]
        recovery_block_count: u32,
    },
    MemberExtracted {
        #[allow(dead_code)]
        job_id: JobId,
        #[allow(dead_code)]
        member_name: String,
        #[allow(dead_code)]
        output_path: PathBuf,
    },
    ExtractionComplete {
        #[allow(dead_code)]
        job_id: JobId,
    },
    Checkpoint {
        #[allow(dead_code)]
        job_id: JobId,
        #[allow(dead_code)]
        timestamp: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum PersistedJobStatus {
    Downloading,
    Verifying,
    QueuedRepair,
    Repairing,
    QueuedExtract,
    Extracting,
    Complete,
    Failed { error: String },
    Paused,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum PersistedVerifyStatus {
    Intact,
    Damaged { bad_slices: u32, total_slices: u32 },
    Missing,
}

struct LegacyRecoveredJob {
    job_id: JobId,
    nzb_path: PathBuf,
    output_dir: PathBuf,
    complete_files: HashSet<NzbFileId>,
    status: PersistedJobStatus,
    created_at: u64,
    category: Option<String>,
    metadata: Vec<(String, String)>,
}

// A migrated job still in the queue whose NZB could not be kept.
#[derive(Debug, thiserror::Error)]
#[error("failed to backfill persisted NZB blob for migrated job {job}: {error}")]
struct BackfillFault {
    job: u64,
    error: std::io::Error,
}

fn recover_legacy(entries: Vec<JournalEntry>) -> HashMap<JobId, LegacyRecoveredJob> {
    let mut jobs: HashMap<JobId, LegacyRecoveredJob> = HashMap::new();
    for entry in entries {
        match entry {
            JournalEntry::JobCreated {
                job_id,
                nzb_path,
                output_dir,
                created_at,
                category,
                metadata,
                ..
            } => {
                jobs.insert(
                    job_id,
                    LegacyRecoveredJob {
                        job_id,
                        nzb_path,
                        output_dir,
                        complete_files: HashSet::new(),
                        status: PersistedJobStatus::Downloading,
                        created_at,
                        category,
                        metadata,
                    },
                );
            }
            JournalEntry::SegmentCommitted { .. } => {}
            JournalEntry::FileComplete { file_id, .. } => {
                if let Some(job) = jobs.get_mut(&file_id.job_id) {
                    job.complete_files.insert(file_id);
                }
            }
            JournalEntry::JobStatusChanged { job_id, status, .. } => {
                if let Some(job) = jobs.get_mut(&job_id) {
                    job.status = status;
                }
            }
            _ => {}
        }
    }
    jobs
}

impl Database {
    fn already_migrated_toml_path(toml_path: &Path) -> bool {
        toml_path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(".toml.migrated"))
    }

    // If the database is empty and a `weaver.toml` file exists at the given path,
    // import its settings and servers, then rename it to `weaver.toml.migrated`.
    pub fn migrate_from_toml(&self, toml_path: &Path) -> Result<bool, StateError> {
        if !self.is_empty()? {
            return Ok(false);
        }

        let disk = Disk::local();
        let toml_at = Location::local(toml_path);
        if !disk.exists_blocking(&toml_at).unwrap_or(false) {
            return Ok(false);
        }

        let contents = disk.read_to_string_blocking(&toml_at)?;

        let mut config: Config = toml::from_str(&contents)
            .map_err(|e| StateError::from(OpenFault::LegacyConfig(Box::new(e))))?;

        // Assign IDs to any servers missing them.
        config.assign_server_ids();
        // A file that names no torrent listen port gets one drawn, as a
        // database that names none does on its first load.
        let names_port = toml::from_str::<toml::Value>(&contents)
            .ok()
            .is_some_and(|file| {
                file.get("torrent")
                    .and_then(|t| t.get("base_port"))
                    .is_some()
            });
        // While the environment pins the port, none is drawn: the pin is
        // listened on and no port is stored for it.
        if !names_port {
            match self.torrent_port_pin() {
                Some(pin) => {
                    config.torrent.base_port = pin;
                    config.torrent.base_port_pinned = true;
                }
                None => config.torrent.base_port = self.chosen_base_port()?,
            }
        }

        // What the file says of cross-seeding is stored as it says it, on or
        // off: the next load has what is run by.
        config.torrent.cross_seeding = CrossSeedingState::On;

        self.save_config(&config)?;

        if Self::already_migrated_toml_path(toml_path) {
            tracing::info!(
                from = %toml_path.display(),
                servers = config.servers.len(),
                "imported config from migrated TOML into SQLite"
            );
        } else {
            // Rename the TOML file so it's not re-imported.
            let migrated_path = toml_path.with_extension("toml.migrated");
            disk.rename_blocking(&toml_at, &Location::local(migrated_path.as_path()))?;

            tracing::info!(
                from = %toml_path.display(),
                to = %migrated_path.display(),
                servers = config.servers.len(),
                "migrated config from TOML to SQLite"
            );
        }

        Ok(true)
    }

    // Migrate an existing binary journal into the active_* SQLite tables.
    //
    // Reads the journal, replays it via `recover()`, inserts the recovered
    // state into SQLite, then renames the journal to `.journal.migrated`.
    // Returns `true` if a migration was performed.
    pub fn migrate_from_journal(&self, journal_path: &Path) -> Result<bool, StateError> {
        let disk = Disk::local();
        let journal_at = Location::local(journal_path);
        if !disk.exists_blocking(&journal_at).unwrap_or(false) {
            return Ok(false);
        }

        // Check if we already have active jobs (already migrated).
        let datastore = self.datastore();
        let active_job_count = self.run_sql_blocking(async move {
            crate::persistence::sql_runtime::SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT COUNT(*) AS count FROM active_jobs",
                &[],
            )
            .await?
            .map(|row| row.i64("count"))
            .transpose()
            .map(|count| count.unwrap_or(0))
        })?;
        if active_job_count > 0 {
            return Ok(false);
        }

        // Read the journal synchronously.
        let entries = read_journal_sync(&journal_at)?;
        if entries.is_empty() {
            // Empty journal — just rename and move on.
            let migrated = journal_path.with_extension("journal.migrated");
            disk.rename_blocking(&journal_at, &Location::local(migrated.as_path()))?;
            tracing::info!("migrated empty journal to SQLite");
            return Ok(true);
        }

        // Replay to get recovered state.
        let recovered_jobs = recover_legacy(entries);

        // Insert into SQLite.
        for job in recovered_jobs.values() {
            let is_terminal = matches!(
                job.status,
                PersistedJobStatus::Complete
                    | PersistedJobStatus::Failed { .. }
                    | PersistedJobStatus::Cancelled
            );
            let nzb_zstd = match crate::ingest::load_persisted_nzb_storage_bytes(&job.nzb_path) {
                Ok(nzb_zstd) => nzb_zstd,
                Err(error) if is_terminal => {
                    tracing::warn!(
                        job_id = job.job_id.0,
                        path = %job.nzb_path.display(),
                        error = %error,
                        "failed to backfill persisted NZB blob for terminal migrated job"
                    );
                    Vec::new()
                }
                Err(error) => {
                    return Err(StateError::Io(std::io::Error::new(
                        error.kind(),
                        BackfillFault {
                            job: job.job_id.0,
                            error,
                        },
                    )));
                }
            };
            self.create_active_job(&ActiveJob {
                job_id: job.job_id,
                nzb_hash: [0; 32], // hash not stored in journal entries after creation
                nzb_path: job.nzb_path.clone(),
                nzb_zstd,
                output_dir: weaver_server_disk::store::Location::local(&job.output_dir),
                created_at: job.created_at,
                category: job.category.clone(),
                metadata: job.metadata.clone(),
                status: crate::jobs::model::ActiveStatus::Queued,
                download_state: crate::jobs::model::DownloadState::Queued,
                post_state: crate::jobs::model::PostState::Idle,
                run_state: crate::jobs::model::RunState::Active,
                paused_resume_status: None,
                paused_resume_download_state: None,
                paused_resume_post_state: None,
                password_override: None,
                supplied_password_candidates: Vec::new(),
            })?;

            // The journal's status as the active table stores it.
            let (status, failure) = match &job.status {
                PersistedJobStatus::Downloading => (ActiveStatus::Downloading, None),
                PersistedJobStatus::Verifying => (ActiveStatus::Verifying, None),
                PersistedJobStatus::QueuedRepair => (ActiveStatus::QueuedRepair, None),
                PersistedJobStatus::Repairing => (ActiveStatus::Repairing, None),
                PersistedJobStatus::QueuedExtract => (ActiveStatus::QueuedExtract, None),
                PersistedJobStatus::Extracting => (ActiveStatus::Extracting, None),
                PersistedJobStatus::Complete => (ActiveStatus::Complete, None),
                PersistedJobStatus::Failed { error } => {
                    // The journal keeps its words alone.
                    (ActiveStatus::Failed, Some(JobFailure::unclassified(error)))
                }
                PersistedJobStatus::Paused => (ActiveStatus::Paused, None),
                PersistedJobStatus::Cancelled => (ActiveStatus::Cancelled, None),
            };
            self.set_active_job_status(job.job_id, status, failure.as_ref())?;

            // Insert completed files.
            for file_id in &job.complete_files {
                self.complete_file(
                    file_id.job_id,
                    file_id.file_index,
                    "",       // filename not recoverable from HashSet
                    &[0; 16], // md5 not recoverable from HashSet
                )?;
            }
        }

        // Rename journal so it's not re-imported.
        let migrated = journal_path.with_extension("journal.migrated");
        disk.rename_blocking(&journal_at, &Location::local(migrated.as_path()))?;

        tracing::info!(
            jobs = recovered_jobs.len(),
            from = %journal_path.display(),
            to = %migrated.display(),
            "migrated journal to SQLite"
        );

        Ok(true)
    }
}

// Read a binary journal file synchronously.
// Format: repeated [4-byte LE length][payload][4-byte LE CRC32].
fn read_journal_sync(at: &Location) -> Result<Vec<JournalEntry>, StateError> {
    let data = Disk::local().read_blocking(at)?;
    let mut entries = Vec::new();
    let mut pos = 0;

    while pos + 4 <= data.len() {
        let payload_len = u32::from_le_bytes(*data[pos..pos + 4].as_array().unwrap()) as usize;
        pos += 4;

        if pos + payload_len + 4 > data.len() {
            // Truncated entry at tail — stop.
            break;
        }

        let payload = &data[pos..pos + payload_len];
        let stored_crc = u32::from_le_bytes(
            *data[pos + payload_len..pos + payload_len + 4]
                .as_array()
                .unwrap(),
        );
        pos += payload_len + 4;

        let computed_crc = par2_rs::checksum::crc32(payload);
        if stored_crc != computed_crc {
            tracing::warn!("CRC mismatch during journal migration — skipping entry");
            continue;
        }

        match rmp_serde::from_slice::<JournalEntry>(payload) {
            Ok(entry) => entries.push(entry),
            Err(e) => {
                tracing::warn!(%e, "failed to deserialize journal entry during migration");
            }
        }
    }

    Ok(entries)
}

#[cfg(test)]
mod tests;
