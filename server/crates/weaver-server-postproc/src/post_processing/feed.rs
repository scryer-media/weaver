// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::post_processing::database::PostprocDatabase;
use crate::post_processing::instances::PostProcessingInstancesQueries;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::error::ScriptStoreFault;

use super::events::{About, EventContext, has_subscriber, run_event};
use super::instances::{InstanceTrigger, ScriptInstance};
use super::model::{ScriptEventLabel, ScriptStatus};
use super::runner::CompatibilityFacts;
use weaver_server_disk::store::{Disk, Location};
use weaver_server_rss::rss::record::RssFeedRow;
use weaver_server_settings::settings::model::SharedConfig;

// Why a feed did not come through its scripts.
#[derive(Debug, thiserror::Error)]
pub enum FeedScriptFault {
    #[error("{0}")]
    Store(StateError),
    #[error("{0}")]
    Task(tokio::task::JoinError),
    // The copy the scripts work on could not be made or read back.
    #[error("{0}")]
    Files(std::io::Error),
    #[error("feed script {script} did not complete: {}", status.as_str())]
    Incomplete {
        script: String,
        status: ScriptStatus,
    },
    #[error("rewritten RSS feed exceeds size limit")]
    RewrittenTooLarge,
}

// Hand a fetched feed to the instances attached to it and return what they
// leave of it.
pub async fn transform_feed<D: PostprocDatabase>(
    db: &D,
    config: &SharedConfig,
    feed: &RssFeedRow,
    body: Vec<u8>,
    ceiling: u64,
) -> Result<Vec<u8>, FeedScriptFault> {
    if feed.scripts.is_empty() {
        return Ok(body);
    }
    let admission_db = db.clone();
    let attached = feed.scripts.clone();
    let feed_id = feed.id;
    let admitted = tokio::task::spawn_blocking(move || {
        let instances = attached_instances(&admission_db, &attached)?;
        let context = EventContext {
            about: About::Other,
            job_id: None,
            event: ScriptEventLabel::Feed(u64::from(feed_id)),
            category: None,
            cwd: PathBuf::new(),
            env: BTreeMap::new(),
            facts: CompatibilityFacts::default(),
            instances: Some(instances),
            scratch: None,
        };
        Ok::<_, StateError>(has_subscriber(&admission_db, &context)?.then_some(context))
    })
    .await
    .map_err(FeedScriptFault::Task)?
    .map_err(FeedScriptFault::Store)?;
    let Some(mut context) = admitted else {
        return Ok(body);
    };
    {
        let config = config.read().await;
        context.facts.data_dir = Some(PathBuf::from(&config.data_dir));
        context.facts.intermediate_dir = Some(PathBuf::from(config.intermediate_dir()));
        context.facts.complete_dir = Some(PathBuf::from(config.complete_dir()));
    }
    let data_dir = context
        .facts
        .data_dir
        .clone()
        .expect("configured data directory");
    let scratch = tokio::task::spawn_blocking(move || {
        Disk::local().create_dir_all_blocking(&Location::local(&data_dir))?;
        let scratch = tempfile::Builder::new()
            .prefix("script-feed-")
            .tempdir_in(data_dir)?;
        Disk::local().write_blocking(&Location::local(scratch.path().join("feed.xml")), &body)?;
        Ok::<_, std::io::Error>(Arc::new(scratch))
    })
    .await
    .map_err(FeedScriptFault::Task)?
    .map_err(FeedScriptFault::Files)?;
    let input = scratch.path().join("feed.xml");
    context.cwd = scratch.path().to_path_buf();
    context.scratch = Some(scratch.clone());
    context
        .env
        .insert("NZBFP_FEEDID".into(), feed.id.to_string());
    context.env.insert(
        "NZBFP_FILENAME".into(),
        input.to_string_lossy().into_owned(),
    );
    let run_id = scratch
        .path()
        .file_name()
        .expect("scratch name")
        .to_string_lossy()
        .into_owned();
    let results = run_event(db, &mut context, &run_id, None, None)
        .await
        .map_err(FeedScriptFault::Store)?;
    if let Some(result) = results.iter().find(|result| {
        matches!(
            result.status,
            ScriptStatus::Failed
                | ScriptStatus::TimedOut
                | ScriptStatus::Cancelled
                | ScriptStatus::Interrupted
        )
    }) {
        return Err(FeedScriptFault::Incomplete {
            script: result.label().to_string(),
            status: result.status,
        });
    }
    drop(context);
    tokio::task::spawn_blocking(move || {
        let _scratch = scratch;
        let body = Disk::local().read_first_blocking(&Location::local(input), ceiling + 1)?;
        if body.len() as u64 > ceiling {
            return Ok(None);
        }
        Ok::<_, std::io::Error>(Some(body))
    })
    .await
    .map_err(FeedScriptFault::Task)?
    .map_err(FeedScriptFault::Files)?
    .ok_or(FeedScriptFault::RewrittenTooLarge)
}

// Refuse a feed's attachments unless each is a feed instance, named once.
pub fn validate_feed_script_selection<D: PostprocDatabase>(
    db: &D,
    ids: &[String],
) -> Result<(), StateError> {
    if ids.is_empty() {
        return Ok(());
    }
    let instances = db.script_instances()?;
    let mut seen = std::collections::BTreeSet::new();
    for id in ids {
        let instance = instances
            .iter()
            .find(|instance| &instance.id == id)
            .ok_or_else(|| StateError::from(ScriptStoreFault::JobMissing(id.to_string())))?;
        if instance.trigger != InstanceTrigger::Feed {
            return Err(StateError::from(ScriptStoreFault::NotOnFeeds(
                instance.name.clone(),
            )));
        }
        if !seen.insert(id) {
            return Err(StateError::from(ScriptStoreFault::AttachedTwice(
                instance.name.clone(),
            )));
        }
    }
    Ok(())
}

// The feed instances behind `ids`, in that order. One that has since been
// deleted or given another trigger is left out.
fn attached_instances<D: PostprocDatabase>(
    db: &D,
    ids: &[String],
) -> Result<Vec<ScriptInstance>, StateError> {
    let mut instances = db.script_instances()?;
    Ok(ids
        .iter()
        .filter_map(|id| {
            let position = instances.iter().position(|instance| {
                &instance.id == id && instance.trigger == InstanceTrigger::Feed
            })?;
            Some(instances.swap_remove(position))
        })
        .collect())
}
