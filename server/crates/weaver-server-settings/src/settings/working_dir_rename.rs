// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job working directory's rename, journalled in the settings table so a
// process interruption between the journal and the move recovers either name.

use weaver_server_base::jobs::ids::JobId;
use weaver_server_disk::store::{Cause, Disk, DiskError, Location};
use weaver_server_jobs::jobs::database::JobsDatabase;
use weaver_server_jobs::jobs::error::SchedulerError;
use weaver_server_jobs::jobs::persistence::JobsPersistenceQueries;
use weaver_server_jobs::jobs::working_dir::{
    MarkerMatch, marker_job_id, match_marker, open_working_directory, owned_working_directory,
    read_working_marker, upgrade_legacy_marker,
};

use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;

pub fn rename_journal_key(id: JobId) -> String {
    format!("working_dir_rename:{}", id.0)
}

pub fn rename_job_working_dir<D: JobsDatabase>(
    db: &D,
    root: &Location,
    old: &Location,
    new: &Location,
    id: JobId,
) -> Result<Location, SchedulerError> {
    // The handle on the source closes before the move: a directory with an
    // open handle cannot be renamed on Windows.
    {
        let dir = owned_working_directory(root, old)?;
        if marker_job_id(&read_working_marker(&dir)?) != Some(id)
            || new.parent().as_ref() != Some(root)
        {
            return Err(
                std::io::Error::other("rename directory belongs to another job or root").into(),
            );
        }
    }
    let named = |at: &Location| {
        at.exact_text().ok_or_else(|| {
            SchedulerError::Internal("path contains invalid UTF-8 characters".to_owned())
        })
    };
    let journal = serde_json::to_string(&(named(old)?, named(new)?))
        .map_err(|error| SchedulerError::Internal(error.to_string()))?;
    db.borrow().set_setting(&rename_journal_key(id), &journal)?;
    recover_working_dir_rename(db, root, old, id)
}

// The journal precedes the atomic move. Either name can survive a process
// interruption; the marker binds the same inode and job under both names.
pub fn recover_working_dir_rename<D: JobsDatabase>(
    db: &D,
    root: &Location,
    current: &Location,
    id: JobId,
) -> Result<Location, SchedulerError> {
    let journal = db.borrow().get_setting(&rename_journal_key(id))?;
    recover_working_dir_rename_from(db, root, current, id, journal)
}

// As `recover_working_dir_rename`, with the job's rename journal already
// read: None when it has none.
pub fn recover_working_dir_rename_from<D: JobsDatabase>(
    db: &D,
    root: &Location,
    current: &Location,
    id: JobId,
    journal: Option<String>,
) -> Result<Location, SchedulerError> {
    let key = rename_journal_key(id);
    let Some(journal) = journal else {
        return Ok(current.clone());
    };
    let (old, new): (String, String) = serde_json::from_str(&journal)
        .map_err(|error| SchedulerError::Internal(error.to_string()))?;
    let (old, new) = (Location::from_text(&old), Location::from_text(&new));
    if old.parent().as_ref() != Some(root)
        || new.parent().as_ref() != Some(root)
        || (*current != old && *current != new)
    {
        return Err(std::io::Error::other(
            "rename journal does not belong to this working directory",
        )
        .into());
    }
    let old_is_there = || {
        Disk::local()
            .exists_blocking(&old)
            .map_err(std::io::Error::from)
    };
    if old != new && old_is_there()? {
        // The handle on the source closes before the move, as above.
        {
            let dir = owned_working_directory(root, &old)?;
            if marker_job_id(&read_working_marker(&dir)?) != Some(id) {
                return Err(std::io::Error::other("rename source belongs to another job").into());
            }
        }
        if let Err(error) = weaver_server_disk::runtime::fs::rename_path_exclusive(&old, &new) {
            let error = DiskError::from(error);
            // A share that went away may have made the move before it could say
            // so: the journal is what finds the directory again.
            if error.cause() != Cause::Offline {
                db.borrow().delete_setting(&key)?;
            }
            return Err(std::io::Error::from(error).into());
        }
    }
    let dir = open_working_directory(root, &new)?;
    let stored = read_working_marker(&dir)?;
    if marker_job_id(&stored) != Some(id)
        || (matches!(
            match_marker(&dir, &old, &stored, id)?,
            MarkerMatch::Mismatch
        ) && matches!(
            match_marker(&dir, &new, &stored, id)?,
            MarkerMatch::Mismatch
        ))
    {
        return Err(
            std::io::Error::other("rename destination has a foreign ownership marker").into(),
        );
    }
    // Once the move succeeds the runtime must use its new path, even if a
    // later persistence write fails. Keep the journal until every step commits.
    let finish = || -> Result<(), SchedulerError> {
        upgrade_legacy_marker(&dir, &new, id)?;
        db.update_active_job_output_dir(id, &new)?;
        db.borrow().delete_setting(&key)?;
        Ok(())
    };
    if let Err(error) = finish() {
        tracing::error!(job_id = id.0, %error, "working directory moved; retaining rename journal for recovery");
    }
    Ok(new)
}
