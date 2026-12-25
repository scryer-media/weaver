// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use weaver_server_disk::store::Location;

use bytes::Bytes;
use weaver_server_base::jobs::ids::{JobId, SegmentId};

use super::engines::harness::{ARTICLE, JOB, Post, finished};
use super::{
    activate_job, job_status_for_assert, new_direct_pipeline_with_backlog, nzb_zstd_for,
    pump_pipeline_runtime_queues, retire_pipeline_database,
};
use crate::history::attributes::EXISTING_DIR_ATTRIBUTE_KEY;
use crate::jobs::graph_checkpoint::JobsGraphCheckpointInternalQueries;
use crate::jobs::model::{FileSpec, JobSpec, JobState, JobStatus, MessageIds, SegmentSpec};
use crate::jobs::persistence::JobsPersistenceInternalQueries;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::pipeline::adoption::{AdoptionGate, AdoptionTestHook};
use crate::pipeline::{
    DecodeDone, DecodeResult, DecodedChunk, Pipeline, PoolServers, SegmentEncoding, SegmentSource,
    YencLayoutAssertions,
};

pub struct AdoptedOutcome {
    pub status: JobStatus,
    pub delivered: BTreeMap<String, Vec<u8>>,
    pub nntp_requests: BTreeMap<(u32, u32), usize>,
    pub category_bytes: u64,
    pub downloaded_bytes: u64,
    // What the job held as its graph came back, before anything of it was
    // dispatched; `None` for a run that never left the pipeline.
    pub restored: Option<RestoredState>,
}

pub struct RestoredState {
    // The adopted files the checkpoint the job came back from recorded.
    pub checkpointed: BTreeSet<u32>,
    // The files the pipeline holds as adopted once the graph is installed.
    pub adopted: BTreeSet<u32>,
    // How many articles of each posted file the graph holds.
    pub in_hand: Vec<usize>,
}

// What the job holds once its graph is back: the adopted set the pipeline
// installed, and each file's articles in hand.
fn restored_state(
    pipeline: &Pipeline,
    job_id: JobId,
    checkpointed: BTreeSet<u32>,
) -> RestoredState {
    let files = pipeline
        .jobs
        .get(&job_id)
        .map_or(0, |state| state.spec.files.len());
    let graph = pipeline.graph_jobs.get(&job_id);
    RestoredState {
        checkpointed,
        adopted: pipeline
            .adopted_files
            .get(&job_id)
            .cloned()
            .unwrap_or_default(),
        in_hand: (0..files as u32)
            .map(|file| {
                graph.map_or(0, |graph| {
                    graph.arrived_ranges(weaver_graph::VolumeIndex(file)).len()
                })
            })
            .collect(),
    }
}

// The adopted files the job's committed checkpoint records, once its
// current state is checkpointed and every queued write has landed.
async fn checkpointed_adopted_files(pipeline: &mut Pipeline, job_id: JobId) -> BTreeSet<u32> {
    pipeline.checkpoint_graph_job(job_id);
    pipeline.flush_graph_checkpoint(job_id);
    pipeline.db.flush_write_queue().await.unwrap();
    pipeline
        .db
        .load_graph_checkpoint(job_id)
        .unwrap()
        .expect("the job's checkpoint committed")
        .adopted_files
}

fn spec_for_posts(posts: &[Post], existing_dir: &Path) -> JobSpec {
    let canonical = std::fs::canonicalize(existing_dir).unwrap();
    let files = posts
        .iter()
        .enumerate()
        .map(|(file_idx, post)| {
            let chunk_size = post.article(ARTICLE);
            let segments = post
                .bytes
                .chunks(chunk_size)
                .enumerate()
                .map(|(ord, chunk)| SegmentSpec {
                    ordinal: ord as u32,
                    article_number: (ord + 1) as u32,
                    bytes: chunk.len() as u32,
                    message_ids: MessageIds::new(vec![format!(
                        "adopt-{file_idx}-{ord}@test.example"
                    )]),
                })
                .collect();
            FileSpec {
                filename: post.name.clone(),
                role: post.role.clone(),
                groups: vec!["alt.binaries.test".to_string()],
                posted_at_epoch: None,
                segments,
            }
        })
        .collect();
    let total_bytes: u64 = posts.iter().map(|post| post.bytes.len() as u64).sum();
    JobSpec {
        name: "adoption-test".to_string(),
        password: None,
        files,
        total_bytes,
        category: Some("test-cat".to_string()),
        metadata: vec![(
            EXISTING_DIR_ATTRIBUTE_KEY.to_string(),
            canonical.to_str().unwrap().to_owned(),
        )]
        .into(),
    }
}

async fn insert_queued_job(
    pipeline: &mut Pipeline,
    job_id: JobId,
    spec: JobSpec,
    category_bytes: Arc<AtomicU64>,
) -> PathBuf {
    let nzb_zstd = nzb_zstd_for(&spec);
    let working_dir = pipeline.intermediate_dir.join(format!("job-{}", job_id.0));
    tokio::fs::create_dir_all(&working_dir).await.unwrap();
    tokio::fs::write(
        crate::jobs::working_dir::working_dir_marker_path(&working_dir),
        [],
    )
    .await
    .unwrap();
    pipeline
        .db
        .create_active_job(&crate::ActiveJob {
            job_id,
            nzb_hash: [0; 32],
            nzb_path: working_dir
                .join(format!("{}.nzb", job_id.0))
                .into_local()
                .unwrap(),
            nzb_zstd,
            output_dir: working_dir.clone(),
            created_at: 0,
            category: spec.category.clone(),
            metadata: spec.metadata.to_vec(),
            status: crate::jobs::model::ActiveStatus::Downloading,
            download_state: crate::jobs::model::DownloadState::Downloading,
            post_state: crate::jobs::model::PostState::Idle,
            run_state: crate::jobs::model::RunState::Active,
            paused_resume_status: None,
            paused_resume_download_state: None,
            paused_resume_post_state: None,
            password_override: None,
            supplied_password_candidates: Vec::new(),
        })
        .unwrap();
    pipeline.db.set_nzb_admitted(job_id, true).unwrap();
    pipeline.nzb_admitted.insert(job_id);
    pipeline.nzb_seen.insert(job_id);
    let par2_bytes = spec.par2_bytes();
    let mut spec = spec;
    let summaries = spec.drop_article_lists();
    pipeline.jobs.insert(
        job_id,
        JobState {
            job_id,
            job_hash: [0; 32],
            spec,
            status: JobStatus::Downloading,
            download_state: crate::jobs::model::DownloadState::Downloading,
            post_state: crate::jobs::model::PostState::Idle,
            run_state: crate::jobs::model::RunState::Active,
            articles: crate::jobs::model::JobArticles::Queued(summaries),
            created_at: std::time::Instant::now(),
            created_at_epoch_ms: crate::jobs::model::epoch_ms_now(),
            queued_repair_at_epoch_ms: None,
            queued_extract_at_epoch_ms: None,
            paused_resume_status: None,
            paused_resume_download_state: None,
            paused_resume_post_state: None,
            failure_error: None,
            delivered: None,
            delivery_left_behind: Vec::new(),
            delivery_source: None,
            delivery_recovery_named: None,
            working_dir: working_dir.clone(),
            downloaded_bytes: 0,
            checkpointed_download_bytes: 0,
            restored_download_floor_bytes: 0,
            downloaded_wire_bytes: 0,
            server_attribution: Default::default(),
            failed_bytes: 0,
            par2_bytes,
            repaired: false,
            support_facts: Default::default(),
            detected_archives: std::collections::HashMap::new(),
            file_identities: std::collections::HashMap::new(),
            staging_dir: None,
            category_bytes: Some(category_bytes),
            nzb_password_candidates: Default::default(),
        },
    );
    pipeline.job_order.push(job_id);
    pipeline.report_all_for_test();
    working_dir.into_local().unwrap()
}

fn decode_result_for(posts: &[Post], segment_id: SegmentId) -> DecodeResult {
    let post = &posts[segment_id.file_id.file_index as usize];
    let chunk_size = post.article(ARTICLE);
    let total = post.bytes.len().div_ceil(chunk_size) as u32;
    let ord = segment_id.segment_number as usize;
    let offset = (ord * chunk_size) as u64;
    let slice = &post.bytes[ord * chunk_size..((ord + 1) * chunk_size).min(post.bytes.len())];
    let crc = crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, slice) as u32;
    let segment = weaver_yenc::Segment {
        file_offset: offset,
        len: slice.len() as u64,
        crc32: crc,
    };
    DecodeResult {
        segment_id,
        raw_size: slice.len() as u64,
        encoding: SegmentEncoding::Yenc,
        yenc_layout: YencLayoutAssertions {
            file_size: post.bytes.len() as u64,
            part: Some(ord as u32 + 1),
            total: Some(total),
            begin: Some(offset + 1),
            end: Some(offset + slice.len() as u64),
        },
        crc_valid: true,
        part_crc_verified: true,
        part_crc: crc,
        truncation_suspected: false,
        expected_file_crc: None,
        data: DecodedChunk::Contiguous(Bytes::copy_from_slice(slice)),
        yenc_name: post.name.clone(),
        checkpoint_plan: weaver_yenc::CheckpointPlan::None,
        segments: vec![segment],
        hashed: Default::default(),
    }
}

fn terminal_status(pipeline: &Pipeline, job_id: JobId) -> Option<JobStatus> {
    let state = pipeline.jobs.get(&job_id)?;
    match state.status {
        JobStatus::Complete | JobStatus::Failed { .. } | JobStatus::Partial => {
            Some(state.status.clone())
        }
        _ => None,
    }
}

fn pop_next_download(pipeline: &mut Pipeline, job_id: JobId) -> Option<SegmentId> {
    let state = pipeline.jobs.get_mut(&job_id)?;
    let active = state.articles.active_mut()?;
    active.download_queue.pop().map(|work| work.segment_id)
}

fn read_delivered_files(complete_dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.is_file() {
                let name = entry.file_name().to_string_lossy().into_owned();
                out.insert(name, std::fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(complete_dir, &mut out);
    out
}

async fn drive_until_terminal(
    pipeline: &mut Pipeline,
    job_id: JobId,
    posts: &[Post],
    nntp_requests: &mut BTreeMap<(u32, u32), usize>,
    last_downloaded_bytes: &mut u64,
) -> JobStatus {
    loop {
        if let Some(state) = pipeline.jobs.get(&job_id) {
            *last_downloaded_bytes = (*last_downloaded_bytes).max(state.downloaded_bytes);
        }
        // 1. Drain any ready adopted messages.
        while let Ok(msg) = pipeline.adopted_rx.try_recv() {
            pipeline.handle_adopted_message(msg);
        }
        // 2. Drain any ready graph mail.
        for said in pipeline.graph_runs.waiting() {
            pipeline.graph_run_said(said);
        }
        // 3. Drain any ready move completions.
        while let Ok(done) = pipeline.move_done_rx.try_recv() {
            pipeline.handle_move_to_complete_done(done).await;
        }
        // 4. Serve any queued NNTP article, once nothing of the job is out
        // on a thread: what a run says of the article before may park this
        // one, and no server answers before the run does.
        super::hear_graph_mail(pipeline, job_id).await;
        if let Some(seg_id) = pop_next_download(pipeline, job_id) {
            *nntp_requests
                .entry((seg_id.file_id.file_index, seg_id.segment_number))
                .or_insert(0) += 1;
            let result = decode_result_for(posts, seg_id);
            pipeline
                .handle_decode_done(DecodeDone::Success {
                    result,
                    source: SegmentSource {
                        servers: PoolServers::none(),
                    },
                })
                .await;
            continue;
        }
        // 5. Run completion check and drain runtime queues.
        if pipeline.jobs.contains_key(&job_id) && !pipeline.adoption_blocks_pass_finish(job_id) {
            pipeline.check_job_completion(job_id).await;
        }
        pump_pipeline_runtime_queues(pipeline).await;

        if finished(pipeline) {
            return job_status_for_assert(pipeline, job_id).expect("finished job has status");
        }
        if let Some(status) = terminal_status(pipeline, job_id) {
            return status;
        }

        // 6. Nothing synchronous left; wait reactively for the next async event.
        tokio::select! {
            Some(msg) = pipeline.adopted_rx.recv() => {
                pipeline.handle_adopted_message(msg);
            }
            Some(said) = pipeline.graph_runs.recv() => {
                pipeline.graph_run_said(said);
            }
            Some(done) = pipeline.move_done_rx.recv() => {
                pipeline.handle_move_to_complete_done(done).await;
            }
            Some(reply) = pipeline.db_reply_rx.recv() => {
                pipeline.handle_db_reply(reply).await;
            }
        }
    }
}

pub async fn run_adopted_job(
    posts: &[Post],
    existing_dir: &Path,
    hook: Option<AdoptionTestHook>,
) -> AdoptedOutcome {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, 16 * 1024 * 1024, 1).await;
    pipeline.adoption_test_hook = hook;
    let category_bytes = Arc::new(AtomicU64::new(0));
    let spec = spec_for_posts(posts, existing_dir);
    insert_queued_job(&mut pipeline, JOB, spec, Arc::clone(&category_bytes)).await;
    activate_job(&mut pipeline, JOB).await;

    let mut nntp_requests = BTreeMap::new();
    let mut downloaded_bytes = 0u64;
    let status = drive_until_terminal(
        &mut pipeline,
        JOB,
        posts,
        &mut nntp_requests,
        &mut downloaded_bytes,
    )
    .await;
    let delivered = read_delivered_files(&complete_dir);
    retire_pipeline_database(pipeline).await;

    AdoptedOutcome {
        status,
        delivered,
        nntp_requests,
        category_bytes: category_bytes.load(Ordering::Acquire),
        downloaded_bytes,
        restored: None,
    }
}

// Run an adopted job, pause deterministically after the first adopted chunk
// has been read and delivered, verify no further disk reads occur after the
// pause, then resume and run to completion.
pub async fn run_adopted_job_pause_during_streaming(
    posts: &[Post],
    existing_dir: &Path,
) -> (AdoptedOutcome, usize, usize) {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, 16 * 1024 * 1024, 1).await;

    let chunks_read = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(AdoptionGate::default());
    pipeline.adoption_test_hook = Some(AdoptionTestHook {
        chunks_read: Arc::clone(&chunks_read),
        pause_after_chunk: Some((1, Arc::clone(&gate))),
        ..AdoptionTestHook::default()
    });

    let category_bytes = Arc::new(AtomicU64::new(0));
    let spec = spec_for_posts(posts, existing_dir);
    insert_queued_job(&mut pipeline, JOB, spec, Arc::clone(&category_bytes)).await;
    activate_job(&mut pipeline, JOB).await;

    let mut nntp_requests = BTreeMap::new();

    // Drive until the first adopted chunk is delivered and the reader hits the gate.
    loop {
        while let Ok(msg) = pipeline.adopted_rx.try_recv() {
            pipeline.handle_adopted_message(msg);
        }
        for said in pipeline.graph_runs.waiting() {
            pipeline.graph_run_said(said);
        }
        if let Some(seg_id) = pop_next_download(&mut pipeline, JOB) {
            *nntp_requests
                .entry((seg_id.file_id.file_index, seg_id.segment_number))
                .or_insert(0) += 1;
            let result = decode_result_for(posts, seg_id);
            pipeline
                .handle_decode_done(DecodeDone::Success {
                    result,
                    source: SegmentSource {
                        servers: PoolServers::none(),
                    },
                })
                .await;
            continue;
        }
        if chunks_read.load(Ordering::Acquire) >= 1 {
            break;
        }
        tokio::select! {
            Some(msg) = pipeline.adopted_rx.recv() => {
                pipeline.handle_adopted_message(msg);
            }
            Some(said) = pipeline.graph_runs.recv() => {
                pipeline.graph_run_said(said);
            }
            Some(reply) = pipeline.db_reply_rx.recv() => {
                pipeline.handle_db_reply(reply).await;
            }
        }
    }

    // Wait for the reader thread to block at the gate after chunk 1.
    gate.reached().await;
    // Drain the first chunk into the pipeline before pausing.
    while let Ok(msg) = pipeline.adopted_rx.try_recv() {
        pipeline.handle_adopted_message(msg);
    }

    let reads_at_pause = chunks_read.load(Ordering::Acquire);

    // Pause the job: park_drained_job checkpoints (sending back the incomplete
    // adopted file first) and release_job_articles sets the reader cancel flag.
    pipeline.pause_job_runtime(JOB).unwrap();
    while pipeline
        .jobs
        .get(&JOB)
        .is_some_and(|state| matches!(state.articles, crate::jobs::model::JobArticles::Active(_)))
    {
        for said in pipeline.graph_runs.waiting() {
            pipeline.graph_run_said(said);
        }
        pipeline.park_drained_jobs();
        if pipeline.jobs.get(&JOB).is_some_and(|state| {
            matches!(state.articles, crate::jobs::model::JobArticles::Active(_))
        }) {
            let said = pipeline.graph_runs.recv().await.unwrap();
            pipeline.graph_run_said(said);
        }
    }

    // Open the gate so the reader thread wakes up; it must see `cancel == true`
    // and exit immediately without reading another chunk.
    gate.open();

    // Resume the job cleanly (clear the test hook so the resumed run doesn't
    // block on the old gate) and drive it to completion.
    pipeline.adoption_test_hook = None;
    pipeline.db.flush_write_queue().await.unwrap();
    let checkpointed = pipeline
        .db
        .load_graph_checkpoint(JOB)
        .unwrap()
        .expect("the paused job's checkpoint committed")
        .adopted_files;
    pipeline.resume_job_runtime(JOB).unwrap();
    activate_job(&mut pipeline, JOB).await;
    let restored = restored_state(&pipeline, JOB, checkpointed);

    let mut downloaded_bytes = 0u64;
    let status = drive_until_terminal(
        &mut pipeline,
        JOB,
        posts,
        &mut nntp_requests,
        &mut downloaded_bytes,
    )
    .await;
    let reads_after_resume = chunks_read.load(Ordering::Acquire);
    let delivered = read_delivered_files(&complete_dir);
    retire_pipeline_database(pipeline).await;

    let outcome = AdoptedOutcome {
        status,
        delivered,
        nntp_requests,
        category_bytes: category_bytes.load(Ordering::Acquire),
        downloaded_bytes,
        restored: Some(restored),
    };
    (outcome, reads_at_pause, reads_after_resume)
}

// What happens to the job once its graph is back from the checkpoint.
pub enum AfterRestore {
    Nothing,
    // The article is sent back, as a decoder that refuted its placement
    // sends it back.
    SendBack { file: u32, ordinal: u32 },
}

// Run an adopted job until the reader has sent `chunks` slices and waits,
// take the job's checkpoint, and drop the pipeline without a pause, as a
// crash would. The pipeline opened again on the same folders restores the
// job from that checkpoint, `after` happens to it, and it runs to the end.
pub async fn run_adopted_job_restarted_after(
    posts: &[Post],
    existing_dir: &Path,
    chunks: usize,
    after: AfterRestore,
) -> AdoptedOutcome {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, 16 * 1024 * 1024, 1).await;
    let chunks_read = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(AdoptionGate::default());
    pipeline.adoption_test_hook = Some(AdoptionTestHook {
        chunks_read: Arc::clone(&chunks_read),
        pause_after_chunk: Some((chunks, Arc::clone(&gate))),
        ..AdoptionTestHook::default()
    });
    let category_bytes = Arc::new(AtomicU64::new(0));
    let spec = spec_for_posts(posts, existing_dir);
    insert_queued_job(&mut pipeline, JOB, spec, Arc::clone(&category_bytes)).await;
    activate_job(&mut pipeline, JOB).await;

    let mut nntp_requests = BTreeMap::new();
    while chunks_read.load(Ordering::Acquire) < chunks {
        while let Ok(msg) = pipeline.adopted_rx.try_recv() {
            pipeline.handle_adopted_message(msg);
        }
        for said in pipeline.graph_runs.waiting() {
            pipeline.graph_run_said(said);
        }
        if let Some(seg_id) = pop_next_download(&mut pipeline, JOB) {
            *nntp_requests
                .entry((seg_id.file_id.file_index, seg_id.segment_number))
                .or_insert(0) += 1;
            let result = decode_result_for(posts, seg_id);
            pipeline
                .handle_decode_done(DecodeDone::Success {
                    result,
                    source: SegmentSource {
                        servers: PoolServers::none(),
                    },
                })
                .await;
            continue;
        }
        if chunks_read.load(Ordering::Acquire) >= chunks {
            break;
        }
        tokio::select! {
            Some(msg) = pipeline.adopted_rx.recv() => {
                pipeline.handle_adopted_message(msg);
            }
            Some(said) = pipeline.graph_runs.recv() => {
                pipeline.graph_run_said(said);
            }
            Some(reply) = pipeline.db_reply_rx.recv() => {
                pipeline.handle_db_reply(reply).await;
            }
        }
    }
    // Every slice the reader sent before it waits is in the channel.
    gate.reached().await;
    while let Ok(msg) = pipeline.adopted_rx.try_recv() {
        pipeline.handle_adopted_message(msg);
    }
    for said in pipeline.graph_runs.waiting() {
        pipeline.graph_run_said(said);
    }
    let checkpointed = checkpointed_adopted_files(&mut pipeline, JOB).await;

    // No pause, no stop: the pipeline is dropped as it stands.
    retire_pipeline_database(pipeline).await;
    gate.open();

    let (mut pipeline, intermediate_dir, _) =
        new_direct_pipeline_with_backlog(&temp_dir, 16 * 1024 * 1024, 1).await;
    let startup = crate::operations::recovery::recover_server_state(
        &pipeline.db,
        &temp_dir.path().join("data"),
        &Location::local(&intermediate_dir),
    )
    .await
    .unwrap();
    let request = startup
        .to_restore
        .into_iter()
        .find(|candidate| candidate.job_id == JOB)
        .expect("the job comes back as in-progress work")
        .request;
    pipeline.restore_job(request).await.unwrap();
    if pipeline
        .jobs
        .get(&JOB)
        .is_some_and(|state| matches!(state.articles, crate::jobs::model::JobArticles::Queued(_)))
    {
        activate_job(&mut pipeline, JOB).await;
    }
    let restored = restored_state(&pipeline, JOB, checkpointed);
    match after {
        AfterRestore::Nothing => {}
        AfterRestore::SendBack { file, ordinal } => {
            pipeline.graph_article_sent_back(SegmentId {
                file_id: weaver_server_base::jobs::ids::NzbFileId {
                    job_id: JOB,
                    file_index: file,
                },
                segment_number: ordinal,
            });
        }
    }

    let mut downloaded_bytes = 0u64;
    let status = drive_until_terminal(
        &mut pipeline,
        JOB,
        posts,
        &mut nntp_requests,
        &mut downloaded_bytes,
    )
    .await;
    let delivered = read_delivered_files(&complete_dir);
    retire_pipeline_database(pipeline).await;
    AdoptedOutcome {
        status,
        delivered,
        nntp_requests,
        category_bytes: category_bytes.load(Ordering::Acquire),
        downloaded_bytes,
        restored: Some(restored),
    }
}
