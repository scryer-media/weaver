// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::settings::service::SettingsServiceQueries;
use std::path::PathBuf;
use weaver_server_history::history::job_history_queries::HistoryQueries;
use weaver_server_history::history::nzbget_state::HistoryNzbgetStateQueries;
use weaver_server_jobs::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
use weaver_server_postproc::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::store::{Disk, Location};
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::events::{EventContext, raise_queue_event};
use weaver_server_postproc::post_processing::facts::{
    CrossSeedFailedFacts, EventFacts, JobFacts, UrlFacts, origin,
};
use weaver_server_postproc::post_processing::handlers::RaisedEvent;
use weaver_server_postproc::post_processing::model::{DirectoryKind, PipelineOutcome, QueueEvent};
use weaver_server_postproc::post_processing::runner::{CompatibilityFacts, JobExecutionContext};

pub use weaver_server_postproc::post_processing::facts::UrlStatus;

fn context<D: PostprocDatabase>(
    db: &D,
    category: Option<String>,
    event: QueueEvent,
) -> Result<EventContext, StateError> {
    let config = db.load_config()?;
    Ok(EventContext::from_job(
        &JobExecutionContext {
            job_id: 0,
            name: String::new(),
            nzb_filename: String::new(),
            category,
            group: None,
            source_url: None,
            working_directory: PathBuf::from(&config.data_dir),
            final_directory: PathBuf::from(&config.data_dir),
            pipeline_outcome: PipelineOutcome::Succeeded,
            par_status: 0,
            unpack_status: 0,
            compatibility: CompatibilityFacts {
                data_dir: Some(PathBuf::from(&config.data_dir)),
                complete_dir: Some(PathBuf::from(config.complete_dir())),
                intermediate_dir: Some(PathBuf::from(config.intermediate_dir())),
                ..Default::default()
            },
        },
        event,
    ))
}

pub async fn url_completed<D: PostprocDatabase>(
    db: &D,
    url: &str,
    category: Option<&str>,
    status: UrlStatus,
) -> Result<(), StateError> {
    if !db.queue_events_possible() {
        return Ok(());
    }
    let worker_db = db.clone();
    let category = category.map(str::to_string);
    let url = url.to_string();
    let facts = EventFacts::jobless().url(UrlFacts {
        url: origin(&url),
        status,
        category: category.clone(),
    });
    tokio::task::spawn_blocking(move || {
        let mut context = context(&worker_db, category, QueueEvent::UrlCompleted)?;
        context.job_id = None;
        context.env.insert("NZBNA_URL".into(), url);
        context
            .env
            .insert("NZBNA_URLSTATUS".into(), status.script_word().into());
        raise_queue_event(&worker_db, RaisedEvent::new(context, facts))
    })
    .await
    .map_err(StateError::TaskEnded)?
}

// Raise CROSS_SEED_FAILED for a torrent that was to be a cross-seed. It is
// of no job: none was made.
pub fn cross_seed_failed<D: PostprocDatabase>(
    db: &D,
    failed: CrossSeedFailedFacts,
) -> Result<(), StateError> {
    if !db.queue_events_possible() {
        return Ok(());
    }
    let mut context = context(db, None, QueueEvent::CrossSeedFailed)?;
    context.job_id = None;
    raise_queue_event(
        db,
        RaisedEvent::new(context, EventFacts::jobless()).cross_seed_failed(failed),
    )
}

pub fn mark_history_good<D: PostprocDatabase>(db: &D, job_id: JobId) -> Result<bool, StateError> {
    mark_history(
        db,
        job_id,
        weaver_server_history::history::nzbget_state::NzbgetMarkStatus::Good,
    )
}

// Record how a client marked a history row and raise NZB_MARKED, or
// TORRENT_MARKED for a torrent's row. GOOD and BAD
// also settle the row's duplicate candidate, as the web UI's marks do.
pub fn mark_history<D: PostprocDatabase>(
    db: &D,
    job_id: JobId,
    mark: weaver_server_history::history::nzbget_state::NzbgetMarkStatus,
) -> Result<bool, StateError> {
    let changed = match mark {
        weaver_server_history::history::nzbget_state::NzbgetMarkStatus::Good => {
            db.mark_semantic_candidate_good(job_id)?
        }
        weaver_server_history::history::nzbget_state::NzbgetMarkStatus::Bad => {
            db.mark_semantic_candidate_bad(job_id)?
        }
        weaver_server_history::history::nzbget_state::NzbgetMarkStatus::Success => false,
    };
    db.set_nzbget_history_mark(job_id.0, mark)?;
    if !db.queue_events_possible() {
        return Ok(changed);
    }
    let Some(history) = db.get_job_history(job_id.0)? else {
        return Ok(changed);
    };
    let event = match history.protocol {
        weaver_server_jobs::jobs::model::Protocol::Nzb => QueueEvent::NzbMarked,
        weaver_server_jobs::jobs::model::Protocol::Torrent => QueueEvent::TorrentMarked,
    };
    let facts = JobFacts {
        job_id: job_id.0,
        name: history.name.clone(),
        category: history.category.clone(),
        protocol: history.protocol,
        size: history.total_bytes,
        downloaded: history.downloaded_bytes,
        tags: Vec::new(),
    };
    let mut context = context(db, history.category, event)?;
    context.job_id = Some(job_id.0);
    context
        .env
        .insert("NZBNA_NZBID".into(), job_id.0.to_string());
    context
        .env
        .insert("NZBNA_LASTID".into(), job_id.0.to_string());
    context.env.insert("NZBNA_NZBNAME".into(), history.name);
    if let Some(path) = history.output_dir {
        context.env.insert("NZBNA_DIRECTORY".into(), path.clone());
        context.facts.directory_kind = DirectoryKind::of(&Location::from_text(&path));
        let at = Location::local(&path);
        if Disk::local()
            .stat_blocking(&at)
            .is_ok_and(|found| found.is_folder())
        {
            context.cwd = path.into();
        }
    }
    context.facts.parameters = history.metadata.to_vec();
    raise_queue_event(db, RaisedEvent::of_job(context, facts, None).marked(mark))?;
    Ok(changed)
}
