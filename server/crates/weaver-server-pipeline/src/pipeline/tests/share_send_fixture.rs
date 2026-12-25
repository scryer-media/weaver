// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Semaphore;
use weaver_server_settings::categories::{CategoryConfig, ShareDestination};

use super::*;
use crate::jobs::share_send::ShareSendRow;
use crate::jobs::{FieldUpdate, JobUpdate, JobsShareSendPersistenceQueries as _};
use crate::pipeline::share_send::{SendEnd, SendEvent, ShareConnector};
use crate::shares::{
    MemoryShare, NamePolicy, Share, ShareConfig, ShareError, SharePath,
    SharesPersistenceQueries as _,
};

// The shares a test's pipelines reach, by saved id.
#[derive(Default)]
pub struct MemoryShares {
    shares: Mutex<BTreeMap<u32, Arc<MemoryShare>>>,
    // Shares whose connections wait to be let through, one permit each.
    gates: Mutex<BTreeMap<u32, Arc<Semaphore>>>,
    connects: Mutex<Vec<u32>>,
    refused: AtomicUsize,
    // What the next connection is answered with, instead of a share.
    answer: Mutex<Option<ShareError>>,
}

impl MemoryShares {
    pub fn get(&self, id: u32) -> Arc<MemoryShare> {
        Arc::clone(&self.shares.lock().unwrap()[&id])
    }

    // Holds every later connection to the share until the gate gives one out.
    pub fn gate(&self, id: u32) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        self.gates.lock().unwrap().insert(id, Arc::clone(&gate));
        gate
    }

    // The shares connected to so far, in order, waiting ones included.
    pub fn connects(&self) -> Vec<u32> {
        self.connects.lock().unwrap().clone()
    }

    pub fn refuse_next(&self) {
        self.refused.fetch_add(1, Ordering::SeqCst);
    }

    pub fn answer_next(&self, error: ShareError) {
        *self.answer.lock().unwrap() = Some(error);
    }
}

#[async_trait::async_trait]
impl ShareConnector for MemoryShares {
    async fn connect(&self, share: &ShareConfig) -> Result<Share, ShareError> {
        self.connects.lock().unwrap().push(share.id);
        let gate = self.gates.lock().unwrap().get(&share.id).cloned();
        if let Some(gate) = gate {
            gate.acquire().await.expect("the gate stays open").forget();
        }
        let refuse = |left: usize| left.checked_sub(1);
        if self
            .refused
            .try_update(Ordering::SeqCst, Ordering::SeqCst, refuse)
            .is_ok()
        {
            return Err(ShareError::ConnectionLost);
        }
        if let Some(error) = self.answer.lock().unwrap().take() {
            return Err(error);
        }
        Ok(self.get(share.id).share())
    }
}

pub fn share_path(path: &str) -> SharePath {
    SharePath::parse(path, NamePolicy::Refuse).unwrap()
}

// Saves a share with room for `room` bytes, and a category of the same name
// that sends to its folder "done".
pub async fn save_share(
    pipeline: &mut Pipeline,
    shares: &Arc<MemoryShares>,
    name: &str,
    room: u64,
) -> u32 {
    let id = pipeline
        .db
        .insert_share(&ShareConfig {
            name: name.to_string(),
            host: "nas.example".to_string(),
            port: 1445,
            share: "media".to_string(),
            username: "weaver".to_string(),
            ..ShareConfig::default()
        })
        .unwrap();
    shares
        .shares
        .lock()
        .unwrap()
        .insert(id, Arc::new(MemoryShare::new(room)));
    reach_shares(pipeline, shares, &[(name, Some(id))]).await;
    id
}

// Has the pipeline connect through `shares`, and adds the categories.
pub async fn reach_shares(
    pipeline: &mut Pipeline,
    shares: &Arc<MemoryShares>,
    categories: &[(&str, Option<u32>)],
) {
    pipeline.share_sends.connector = Arc::clone(shares) as Arc<dyn ShareConnector>;
    pipeline.share_sends.checkpoint_every = 64 * 1024;
    let mut config = pipeline.config.write().await;
    for (name, share_id) in categories {
        let id = config.categories.len() as u32 + 1;
        config.categories.push(CategoryConfig {
            id,
            name: (*name).to_string(),
            dest_dir: None,
            aliases: String::new(),
            seeding: None,
            torrent_route: false,
            unpack: None,
            upload_cap: Default::default(),
            content_layout: None,
            incomplete: Default::default(),
            share_dest: share_id.map(|share_id| ShareDestination {
                share_id,
                folder: "done".to_string(),
            }),
        });
    }
}

// Files the job under the category, as an operator's edit does.
pub async fn file_under(pipeline: &mut Pipeline, job_id: JobId, category: &str) {
    super::history_fixture::update_job(
        pipeline,
        job_id,
        JobUpdate {
            category: FieldUpdate::Set(category.to_string()),
            ..JobUpdate::default()
        },
    )
    .await;
}

// Delivers a job of `payload.bin` and `sidecar.nfo` filed under `category`
// and hears its move finish. Answers the delivered folder.
pub async fn deliver(
    pipeline: &mut Pipeline,
    job_id: JobId,
    name: &str,
    category: &str,
    payload: &[u8],
) -> Location {
    deliver_with(pipeline, job_id, name, category, payload, |_| {}).await
}

// As `deliver`, with `touch` handed the delivered folder before the job goes
// on from its move.
pub async fn deliver_with(
    pipeline: &mut Pipeline,
    job_id: JobId,
    name: &str,
    category: &str,
    payload: &[u8],
    touch: impl FnOnce(&Path),
) -> Location {
    let working_dir = insert_delivered_job(pipeline, job_id, name, "payload.bin", payload).await;
    file_under(pipeline, job_id, category).await;
    std::fs::write(working_dir.join("sidecar.nfo"), b"sidecar").unwrap();
    crate::jobs::working_dir::stamp_working_dir(
        &pipeline.intermediate_dir,
        &Location::local(working_dir.as_path()),
        job_id,
    )
    .await
    .unwrap();
    let (_, done) = super::delivery_fixture::until_the_move(pipeline, job_id, working_dir).await;
    assert!(done.succeeded());
    let dest = pipeline.reserved_complete_destinations[&job_id].clone();
    touch(&dest);
    done.deliver(pipeline).await;
    dest
}

// What the pipeline heard of its sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heard {
    Underway(JobId),
    Ended(JobId),
    Destination(JobId),
}

pub async fn hear_send(pipeline: &mut Pipeline) -> Heard {
    let event = pipeline.share_sends.events_rx.recv().await.unwrap();
    let heard = match &event {
        SendEvent::Underway { job_id, .. } => Heard::Underway(*job_id),
        SendEvent::Done { job_id, .. } => Heard::Ended(*job_id),
        SendEvent::Destination { job_id, .. } => Heard::Destination(*job_id),
    };
    pipeline.handle_share_send_event(event);
    heard
}

// Hears the pipeline's sends until an attempt of the job has ended.
pub async fn hear_send_end(pipeline: &mut Pipeline, job_id: JobId) {
    while hear_send(pipeline).await != Heard::Ended(job_id) {}
    settle_failed_releases(pipeline).await;
}

// As the network's reload wakes them.
pub fn network_reloaded(pipeline: &mut Pipeline) {
    pipeline.retry_all_share_sends();
}

// The waiting sends' retry times come.
pub fn retries_come_due(pipeline: &mut Pipeline) {
    assert!(pipeline.share_sends.next_retry_at().is_some());
    pipeline.share_sends.bring_retries_forward();
    pipeline.retry_due_share_sends();
}

pub fn retry_planned(pipeline: &Pipeline) -> bool {
    pipeline.share_sends.next_retry_at().is_some()
}

pub async fn send_row(pipeline: &Pipeline, job_id: JobId) -> Option<ShareSendRow> {
    pipeline.db.flush_write_queue().await.unwrap();
    pipeline.db.load_share_send(job_id).unwrap()
}

pub fn set_partial(pipeline: &mut Pipeline, job_id: JobId) {
    pipeline.jobs.get_mut(&job_id).unwrap().delivered =
        Some(crate::post_processing::model::DeliveredVerdict {
            partial: true,
            shortfall_stage: crate::post_processing::model::PipelineFailureStage::Download,
            shortfall_message: None,
            recovery_verified: false,
            unpacked: false,
        });
}

// A message as an attempt of an earlier life of the job would send it.
pub fn hear_a_stale_end(pipeline: &mut Pipeline, job_id: JobId, share_id: u32) {
    pipeline.handle_share_send_event(SendEvent::Done {
        job_id,
        share_id,
        run: u64::MAX,
        end: SendEnd::Nothing,
    });
}

// Restarts on the same directories and restores the job as startup does.
pub async fn restart_mid_send(
    temp: &TempDir,
    intermediate_dir: &Path,
    job_id: JobId,
    status: JobStatus,
    shares: &Arc<MemoryShares>,
    categories: &[(&str, Option<u32>)],
) -> Pipeline {
    let (mut restored, _, _) = new_direct_pipeline(temp).await;
    reach_shares(&mut restored, shares, categories).await;
    let startup = crate::operations::recovery::recover_server_state(
        &restored.db,
        &temp.path().join("data"),
        &Location::local(intermediate_dir),
    )
    .await
    .unwrap();
    let request = startup
        .to_restore
        .into_iter()
        .find(|candidate| candidate.job_id == job_id)
        .expect("the job comes back")
        .request;
    assert_eq!(request.status, status);
    restored.restore_job(request).await.unwrap();
    restored
}
