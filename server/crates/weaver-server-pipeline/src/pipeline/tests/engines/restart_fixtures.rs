// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A graph job restarted after every new article it is served: the pipeline is
// dropped as a crash drops it, a new one stands up over the same database
// and directories, and the job is restored from its checkpoint. The job
// must finish as a run that never restarted finishes, and the only articles
// it asks for again are the ones it held in memory when it went down.

use super::harness::serve;
use std::collections::{BTreeMap, BTreeSet};

use super::harness::{
    GraphView, JOB, Outcome, Post, Scenario, article_decoded, collect, finished, observe, par2_set,
    par3_set, run, serve_work, take_retry,
};
use crate::jobs::graph_checkpoint::JobsGraphCheckpointInternalQueries;
use crate::jobs::model::JobStatus;
use crate::pipeline::download::queue::DownloadWork;
use crate::pipeline::tests::{
    insert_active_job, job_status_for_assert, new_direct_pipeline_with_backlog,
    pump_pipeline_runtime_queues, retire_pipeline_database,
};
use crate::pipeline::{Pipeline, PipelineEvent};

pub fn backlog_base_bytes() -> usize {
    16 * 1024 * 1024
}

// What a restarted run came to.
pub struct Restarted {
    pub status: Option<JobStatus>,
    pub files: BTreeMap<String, Vec<u8>>,
    // What the job left in the intermediate directory: a failed job's output.
    pub retained_files: BTreeMap<String, Vec<u8>>,
    // Every article asked for again though no restart since it was last
    // served found it in memory: its bytes were on disk when asked.
    pub from_disk: BTreeSet<(u32, u32)>,
    // Every article some restart found in memory.
    pub in_memory: BTreeSet<(u32, u32)>,
    pub restarts: usize,
    // Every article in the order it was asked for.
    pub order: Vec<(u32, u32)>,
    // The graph job as last seen before it finished, across every restart.
    pub graph: GraphView,
    // Every event the pipeline that finished the job sent, from its start
    // on, in order.
    pub events: Vec<PipelineEvent>,
}

// Called with each checkpoint as it stood when the pipeline went down.
pub(in crate::pipeline::tests) type Inspect<'a> =
    &'a mut dyn FnMut(&crate::jobs::graph_checkpoint::GraphCheckpoint);

pub(in crate::pipeline::tests) async fn run_restarting_inspecting(
    scenario: &Scenario,
    inspect: Inspect<'_>,
) -> Restarted {
    run_restarting_at_inspecting(scenario, inspect, Down::Crash, &|_| true).await
}

// How the pipeline goes down: as a crash drops it, shut down, or as a crash
// that also loses the file written for the member of this output name, so
// the restore finds no article holding its bytes on disk, or that cuts
// that file to the length given, as a disk that lost its tail leaves it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Down<'a> {
    Crash,
    Shutdown,
    Losing(&'a str),
    Cutting(&'a str, u64),
    // As a crash, once the object over the first root member that has one
    // refused it for its holds, as an older build's did.
    RefusingForHolds,
    // As a crash, once, the first time the job holds a volume lifted out of
    // its namespace and is not finished: between a lift and the read of the
    // set the volume rose to. Only there, not after articles.
    Lifting,
    // As a crash, once, after the first article served once a run has
    // refused to make the members it makes and the job is not finished:
    // between the refusal and the job's end. Only there.
    RunRefused,
}

// As `run_restarting_inspecting`, going down as `down` says and only after the articles
// `at` picks: the nth article asked for the first time, counted from one.
pub(in crate::pipeline::tests) async fn run_restarting_at_inspecting(
    scenario: &Scenario,
    inspect: Inspect<'_>,
    down: Down<'_>,
    at: &dyn Fn(usize) -> bool,
) -> Restarted {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let mut sent = pipeline.event_tx.subscribe();

    let mut requests = BTreeMap::new();
    let mut order = Vec::new();
    // What some restart found in memory since the article was last served.
    let mut owed = BTreeSet::new();
    let mut from_disk = BTreeSet::new();
    let mut in_memory = BTreeSet::new();
    // What the last server to answer spoiled.
    let mut spoiled = BTreeSet::new();
    let mut restarts = 0;
    let mut quiet = 0;
    let mut graph = GraphView::default();
    let mut reads = 0;
    let mut lifting = down == Down::Lifting;
    let mut refusing = down == Down::RunRefused;
    loop {
        // Down between a lift and the read of the set it rose to, once.
        if lifting
            && !finished(&pipeline)
            && pipeline
                .graph_jobs
                .get(&JOB)
                .is_some_and(|job| job.tree().lifts() > 0)
        {
            lifting = false;
            pipeline = restart(&temp_dir, pipeline, scenario, &mut owed, &mut *inspect).await;
            sent = pipeline.event_tx.subscribe();
            graph.restarted();
            crate::pipeline::tests::hear_rewalks(&mut pipeline, JOB).await;
            in_memory.extend(owed.iter().copied());
            restarts += 1;
        }
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            order.push(article);
            let asked = requests.entry(article).or_insert(0usize);
            *asked += 1;
            let first = *asked == 1;
            // A body a server spoiled was never held whole: asking for it
            // again, of any server, is no refetch of what is on disk.
            if !owed.remove(&article) && !first && !spoiled.contains(&article) {
                from_disk.insert(article);
            }
            let server = (0..)
                .find(|server| !work.exclude_servers.contains(*server))
                .unwrap();
            if scenario.spoils(server, article) {
                spoiled.insert(article);
            } else {
                spoiled.remove(&article);
            }
            serve_work(&mut pipeline, scenario, &work).await;
            observe(&pipeline, &mut graph, &mut reads);
            if finished(&pipeline) {
                break;
            }
            if refusing
                && pipeline
                    .graph_jobs
                    .get(&JOB)
                    .is_some_and(|job| !job.writer().unmade(job.tree()).is_empty())
            {
                refusing = false;
                pipeline = restart(&temp_dir, pipeline, scenario, &mut owed, &mut *inspect).await;
                sent = pipeline.event_tx.subscribe();
                graph.restarted();
                in_memory.extend(owed.iter().copied());
                restarts += 1;
                continue;
            }
            // Only after an article asked for the first time: what a restart
            // fetches again comes back before the next one, so the run moves.
            // A live run is no reason to wait: the checkpoint describes what
            // is on disk, never how far a run has read.
            if first && !matches!(down, Down::Lifting | Down::RunRefused) && at(requests.len()) {
                if down == Down::RefusingForHolds {
                    pipeline
                        .graph_jobs
                        .get_mut(&JOB)
                        .expect("the graph job")
                        .refuse_for_holds()
                        .expect("refused for its holds");
                }
                if down == Down::Shutdown {
                    shut_down(&mut pipeline).await;
                }
                let working_dir = pipeline.jobs[&JOB].working_dir.clone();
                let mut going_down = |rows: &crate::jobs::graph_checkpoint::GraphCheckpoint| {
                    if let Down::Losing(name) = down {
                        std::fs::remove_file(working_dir.join(name))
                            .expect("the member's file is on disk to lose");
                    }
                    if let Down::Cutting(name, length) = down {
                        std::fs::OpenOptions::new()
                            .write(true)
                            .open(working_dir.join(name))
                            .and_then(|file| file.set_len(length))
                            .expect("the member's file is on disk to cut");
                    }
                    inspect(rows);
                };
                let figures = |pipeline: &Pipeline| {
                    pipeline
                        .job_report(JOB)
                        .map(|report| (report.remaining_bytes, report.wanted_bytes))
                };
                let before = figures(&pipeline);
                pipeline = restart(&temp_dir, pipeline, scenario, &mut owed, &mut going_down).await;
                sent = pipeline.event_tx.subscribe();
                graph.restarted();
                // Its recovery reads what arrived of it again before the job
                // fetches: the figures stand once that is heard.
                crate::pipeline::tests::hear_rewalks(&mut pipeline, JOB).await;
                if let (Some(before), Some(after)) = (before, figures(&pipeline)) {
                    graph.restored_remaining.push((before, after));
                }
                let running = pipeline
                    .graph_jobs
                    .get(&JOB)
                    .is_some_and(|job| job.awaits_mail());
                let queued = pipeline.jobs.get(&JOB).is_some_and(|state| {
                    state
                        .articles
                        .active()
                        .is_some_and(|active| !active.download_queue.is_empty())
                });
                if running && queued {
                    graph.fetching_while_running += 1;
                }
                in_memory.extend(owed.iter().copied());
                restarts += 1;
            }
        }
        if finished(&pipeline) {
            break;
        }
        let before = requests.values().sum::<usize>();
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        observe(&pipeline, &mut graph, &mut reads);
        if finished(&pipeline) {
            break;
        }
        if pipeline
            .graph_jobs
            .get(&JOB)
            .is_some_and(|job| job.awaits_mail())
        {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            pipeline.graph_run_said(said);
            observe(&pipeline, &mut graph, &mut reads);
            continue;
        }
        if take_retry(&mut pipeline).await {
            continue;
        }
        let queued = pipeline.jobs.get(&JOB).map_or(0, |state| {
            state.articles.active().unwrap().download_queue.len()
        });
        if queued == 0 && requests.values().sum::<usize>() == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "restarted job stalled at {:?}: {:?}",
                job_status_for_assert(&pipeline, JOB),
                pipeline
                    .graph_jobs
                    .get(&JOB)
                    .map(|job| job.recovery_summary())
            );
        } else {
            quiet = 0;
        }
    }
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    let mut files = BTreeMap::new();
    collect(&complete_dir, &complete_dir, &mut files);
    let mut events = Vec::new();
    drain(&mut sent, &mut events);
    retire_pipeline_database(pipeline).await;
    Restarted {
        status,
        files,
        retained_files: BTreeMap::new(),
        from_disk,
        in_memory,
        restarts,
        order,
        graph,
        events,
    }
}

// The next article the download queue hands out: the earliest of the
// scenario's `first` it holds, else its next, or with `together` the one
// whose turn comes first, a turn of each named post at a time; the rest stay
// queued.
pub fn next_work(pipeline: &mut Pipeline, scenario: &Scenario) -> Option<DownloadWork> {
    let crate::jobs::model::JobState { articles, spec, .. } = pipeline.jobs.get_mut(&JOB)?;
    let queue = &mut articles.active_mut().unwrap().download_queue;
    if scenario.together.is_empty() && scenario.first.is_empty() {
        return queue.pop().map(|item| item.dispatched(spec));
    }
    let mut queued = Vec::new();
    while let Some(work) = queue.pop() {
        queued.push(work.dispatched(spec));
    }
    let article = |work: &DownloadWork| {
        (
            work.segment_id.file_id.file_index,
            work.segment_id.segment_number,
        )
    };
    let early = scenario
        .first
        .iter()
        .find_map(|wanted| queued.iter().position(|work| article(work) == *wanted));
    if early.is_some() || scenario.together.is_empty() {
        let next = (!queued.is_empty()).then(|| queued.remove(early.unwrap_or(0)));
        for work in queued {
            queue.push(work);
        }
        return next;
    }
    let turn = |work: &DownloadWork| {
        let file = work.segment_id.file_id.file_index;
        let at = scenario.together.iter().position(|named| *named == file);
        (
            work.segment_id.segment_number,
            at.unwrap_or(scenario.together.len()),
        )
    };
    let first = (0..queued.len()).min_by_key(|at| turn(&queued[*at]))?;
    let next = queued.remove(first);
    for work in queued {
        queue.push(work);
    }
    Some(next)
}

// A shutdown hands every article in flight on to the job, hears every run
// out on a thread and stops it where it stands: what a run read is on its
// shelf for the restored job, and nothing of the job is out when the
// pipeline is down.
async fn shut_down(pipeline: &mut Pipeline) {
    pipeline.drain().await;
    assert!(
        !pipeline
            .graph_jobs
            .get(&JOB)
            .is_some_and(|job| job.awaits_mail()),
        "the drain left a run or a repair of the job out on its thread"
    );
}

// The pipeline goes down with what it held in memory, and a new one restores
// the job from what reached the database.
pub(in crate::pipeline::tests) async fn restart(
    temp_dir: &tempfile::TempDir,
    pipeline: Pipeline,
    scenario: &Scenario,
    in_memory: &mut BTreeSet<(u32, u32)>,
    inspect: Inspect<'_>,
) -> Pipeline {
    restart_heard(temp_dir, pipeline, scenario, in_memory, inspect)
        .await
        .0
}

// As `restart`, with every event the new pipeline sends from before it
// restores the job.
pub(super) async fn restart_heard(
    temp_dir: &tempfile::TempDir,
    pipeline: Pipeline,
    scenario: &Scenario,
    in_memory: &mut BTreeSet<(u32, u32)>,
    inspect: Inspect<'_>,
) -> (Pipeline, tokio::sync::broadcast::Receiver<PipelineEvent>) {
    let mut pipeline = pipeline;
    // These restarts exercise a committed step. The coalescing tests cover
    // the coverage a crash loses before the writer's barrier is due.
    pipeline.flush_graph_checkpoint(JOB);
    in_memory.extend(pipeline.graph_jobs[&JOB].in_memory());
    // Boxed: the restore's future is large, and a caller's frame holds it
    // once already.
    Box::pin(restart_as_it_stands(temp_dir, pipeline, scenario, inspect)).await
}

// The pipeline dropped as it stands and the next made over the same
// folders, the job restored from the database's rows: a restart of a job
// whose graph is not live, as one held for a full disk.
pub(in crate::pipeline::tests) async fn restart_as_it_stands(
    temp_dir: &tempfile::TempDir,
    pipeline: Pipeline,
    scenario: &Scenario,
    inspect: Inspect<'_>,
) -> (Pipeline, tokio::sync::broadcast::Receiver<PipelineEvent>) {
    let working_dir = pipeline.jobs[&JOB].working_dir.clone();
    let db = pipeline.db.clone();
    retire_pipeline_database(pipeline).await;
    drop(db);

    let (mut pipeline, _, _) =
        new_direct_pipeline_with_backlog(temp_dir, backlog_base_bytes(), 1).await;
    let heard = pipeline.event_tx.subscribe();
    scenario.prepare(&mut pipeline);
    let rows = pipeline
        .db
        .load_graph_checkpoint(JOB)
        .unwrap()
        .expect("the forced checkpoint committed");
    inspect(&rows);
    pipeline
        .restore_job(crate::RestoreJobRequest {
            job_id: JOB,
            job_hash: [0; 32],
            spec: scenario.spec(),
            detected_archives: Default::default(),
            file_identities: Default::default(),
            status: JobStatus::Downloading,
            download_state: None,
            post_state: None,
            run_state: None,
            queued_repair_at_epoch_ms: None,
            queued_extract_at_epoch_ms: None,
            paused_resume_status: None,
            paused_resume_download_state: None,
            paused_resume_post_state: None,
            working_dir,
            restart: None,
        })
        .await
        .unwrap();
    assert!(
        !pipeline.blocked_restores.contains_key(&JOB),
        "a checkpointed graph job restores"
    );
    assert!(
        pipeline.graph_jobs.contains_key(&JOB)
            || (pipeline.pending_graph_terminals.contains_key(&JOB)
                && pipeline.retiring_graph_jobs.contains_key(&JOB))
            || matches!(
                job_status_for_assert(&pipeline, JOB),
                Some(JobStatus::Failed { .. })
            ),
        "the restored graph is active or has failed; each scenario checks its expected outcome"
    );
    (pipeline, heard)
}

// The restarted run finished as the uninterrupted one did, and asked again
// only for what some restart since it last fetched it had in memory.
pub fn assert_restarted(restarted: &Restarted, whole: &Outcome) {
    assert!(restarted.restarts > 0, "the run restarted");
    assert_eq!(restarted.status, whole.status, "status");
    assert_eq!(
        restarted.files.keys().collect::<Vec<_>>(),
        whole.files.keys().collect::<Vec<_>>(),
        "delivered names"
    );
    for (name, bytes) in &whole.files {
        assert!(restarted.files[name] == *bytes, "{name}: delivered bytes");
    }
    assert!(
        restarted.from_disk.is_empty(),
        "fetched again though on disk: {:?}",
        restarted.from_disk
    );
}

// The run with no restart is given back, for a row to ask more of it.
pub async fn restart_row(scenario: Scenario) -> Outcome {
    let whole = run(&scenario).await;
    assert!(whole.completed(), "{:?} {:?}", whole.status, whole.failure);
    let restarted = run_restarting_inspecting(&scenario, &mut |_| {}).await;
    assert_restarted(&restarted, &whole);
    whole
}

pub const SECRET: &str = "lantern-restart-secret";

pub fn with_par2(mut posts: Vec<Post>, blocks: u32) -> Vec<Post> {
    let files: Vec<(String, Vec<u8>)> = posts
        .iter()
        .map(|post| (post.name.clone(), post.bytes.clone()))
        .collect();
    let named: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    posts.extend(par2_set("lantern", &named, blocks));
    posts
}

pub struct CheckpointView<'a>(&'a crate::jobs::graph_checkpoint::GraphCheckpoint);

impl CheckpointView<'_> {
    pub fn member_crc32<'a>(&'a self, name: &'a str) -> impl Iterator<Item = Option<i64>> + 'a {
        self.0
            .members
            .iter()
            .filter(move |member| member.name == name)
            .map(|member| member.crc32)
    }

    pub fn checkpoint_blobs(&self) -> Vec<Vec<u8>> {
        let mut blobs: Vec<Vec<u8>> = Vec::new();
        for node in &self.0.nodes {
            blobs.push(node.facts.clone());
            blobs.extend(node.volumes.iter().cloned());
            blobs.push(node.kind.as_str().as_bytes().to_vec());
            blobs.extend(
                node.reason
                    .iter()
                    .map(|reason| reason.text().as_bytes().to_vec()),
            );
            blobs.extend(
                node.winning_password
                    .iter()
                    .map(|index| index.to_le_bytes().to_vec()),
            );
        }
        for member in &self.0.members {
            blobs.push(member.name.as_bytes().to_vec());
            blobs.push(member.output_name.as_bytes().to_vec());
        }
        for crypt in &self.0.crypt {
            blobs.push(crypt.seed.clone());
        }
        for part in &self.0.parts {
            blobs.push(part.bytes.to_vec());
        }
        blobs
    }

    pub fn member_in_root(&self, name: &str) -> Option<(bool, bool, String)> {
        let row = self
            .0
            .members
            .iter()
            .find(|row| row.node == 0 && row.name == name)?;
        Some((row.buried, row.owner.is_none(), format!("{row:?}")))
    }

    pub fn feed_verdict(&self) -> Option<(String, BTreeSet<u32>)> {
        let verdict = self.0.feed_verdict.as_ref()?;
        Some((
            verdict.stop.to_string(),
            verdict.abandoned_files().collect(),
        ))
    }

    pub fn member_provenance(&self, name: &str) -> Option<Vec<&str>> {
        let member = self.0.members.iter().find(|row| row.name == name)?;
        Some(
            self.0
                .coverage
                .iter()
                .filter(|row| row.node == member.node && row.member == member.member)
                .map(|row| row.provenance.as_str())
                .collect(),
        )
    }

    pub fn closed_copy_members(&self) -> impl Iterator<Item = (&str, &str, bool)> {
        self.0
            .members
            .iter()
            .filter(|row| row.closed)
            .filter_map(|copy| {
                let into = copy.copy_of?;
                let member = self
                    .0
                    .members
                    .iter()
                    .find(|row| row.node == copy.node && row.member == into)
                    .expect("a copy's member is checkpointed");
                Some((copy.name.as_str(), member.name.as_str(), member.closed))
            })
    }

    pub fn hold_counts(&self) -> (usize, usize) {
        let on_file = self.0.holds.iter().filter(|row| row.on_file).count();
        (self.0.holds.len() - on_file, on_file)
    }

    pub fn member_refusals(&self) -> impl Iterator<Item = String> + '_ {
        self.0
            .members
            .iter()
            .filter_map(|row| row.refused.as_ref())
            .map(|why| why.text().to_string())
    }

    pub fn has_lifted_members(&self) -> bool {
        self.0.members.iter().any(|member| member.lifted.is_some())
    }
}

pub async fn run_restarting_with_checkpoints(
    scenario: &Scenario,
    inspect: &mut dyn FnMut(CheckpointView<'_>),
) -> Restarted {
    run_restarting_inspecting(scenario, &mut |rows| inspect(CheckpointView(rows))).await
}

pub async fn run_restarting(scenario: &Scenario) -> Restarted {
    run_restarting_inspecting(scenario, &mut |_| {}).await
}

pub async fn run_restarting_at(
    scenario: &Scenario,
    inspect: &mut dyn FnMut(CheckpointView<'_>),
    down: Down<'_>,
    at: &dyn Fn(usize) -> bool,
) -> Restarted {
    run_restarting_at_inspecting(
        scenario,
        &mut |rows| inspect(CheckpointView(rows)),
        down,
        at,
    )
    .await
}

// Each file posted under `names[i]`, then one PAR3 set describing them by
// their own names, posted under `set`.
pub fn with_par3(files: &[(&str, Vec<u8>)], names: &[&str], set: &str) -> Vec<Post> {
    let described: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    let mut posts: Vec<Post> = files
        .iter()
        .zip(names)
        .map(|((_, bytes), name)| Post::plain(name, bytes.clone()))
        .collect();
    posts.extend(par3_set(set, &described, 2));
    posts
}

// Every event `pipeline` sent since `sent` subscribed, kept in order.
pub(super) fn drain(
    sent: &mut tokio::sync::broadcast::Receiver<PipelineEvent>,
    into: &mut Vec<PipelineEvent>,
) {
    loop {
        match sent.try_recv() {
            Ok(event) => into.push(event),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
            Err(error) => panic!("the run's events were not all kept: {error}"),
        }
    }
}

// What a run restarted once after its repair came to.
pub struct RestartedDone {
    pub status: Option<JobStatus>,
    pub files: BTreeMap<String, Vec<u8>>,
    // Every event either pipeline sent from admission on, in order.
    pub events: Vec<PipelineEvent>,
}

// The job served as `run` serves it, and the pipeline drained and taken down
// once, the first time a repair of the job is out on a thread. Whether the
// restored job lent a repair again.
//
// The first repair stands on its thread until the shutdown has started, so
// it comes back stopped however fast its thread is: one let run could end
// before the drain stopped it, and would leave nothing to lend again.
pub async fn run_restarted_while_repairing(scenario: &Scenario) -> (RestartedDone, bool) {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let hold = pipeline
        .graph_jobs
        .get_mut(&JOB)
        .expect("the job is a graph job")
        .hold_next_repair();
    let mut sent = pipeline.event_tx.subscribe();
    let mut events = Vec::new();
    let mut in_memory = BTreeSet::new();
    let (mut restarted, mut lent_again) = (false, false);
    let mut quiet = 0;
    let mut asked = 0usize;
    loop {
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            asked += 1;
            serve(&mut pipeline, scenario, article).await;
        }
        if finished(&pipeline) {
            break;
        }
        let before = asked;
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        if finished(&pipeline) {
            break;
        }
        let (awaits_mail, repair_out) = pipeline
            .graph_jobs
            .get(&JOB)
            .map_or((false, false), |job| (job.awaits_mail(), job.repair_out()));
        if repair_out && restarted {
            lent_again = true;
        }
        if repair_out && !restarted {
            // A repair out writes the job's files: the drain waits for it to
            // its end rather than for a bound.
            assert!(pipeline.graph_drain_waits_for_loans());
            // The shutdown the drain starts, started before the repair is
            // let go: the repair finds it as it begins.
            pipeline
                .shared_state
                .shutdown_started()
                .store(true, std::sync::atomic::Ordering::Release);
            hold.let_go();
            pipeline.drain().await;
            assert!(
                !pipeline.graph_jobs[&JOB].awaits_mail(),
                "the drain left the job's repair out on its thread"
            );
            assert!(!pipeline.graph_drain_waits_for_loans());
            drain(&mut sent, &mut events);
            (pipeline, sent) =
                restart_heard(&temp_dir, pipeline, scenario, &mut in_memory, &mut |_| {}).await;
            restarted = true;
            continue;
        }
        if awaits_mail {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            pipeline.graph_run_said(said);
            continue;
        }
        if asked == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "restarted job stalled at {:?}",
                job_status_for_assert(&pipeline, JOB)
            );
        } else {
            quiet = 0;
        }
    }
    assert!(restarted, "a repair went out before the job finished");
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    drain(&mut sent, &mut events);
    let mut files = BTreeMap::new();
    collect(&complete_dir, &complete_dir, &mut files);
    retire_pipeline_database(pipeline).await;
    let done = RestartedDone {
        status,
        files,
        events,
    };
    (done, lent_again)
}

// The job served as `run` serves it, with its working directory's internal
// folder turned into a plain file the first time a repair of the job is
// out, before the repair reads: what a mount that says the folder exists,
// and then that it is not there, leaves. The job's status, and how many
// times a repair of it was lent.
pub async fn run_folder_gone_while_repairing(scenario: &Scenario) -> (Option<JobStatus>, usize) {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let hold = pipeline
        .graph_jobs
        .get_mut(&JOB)
        .expect("the job is a graph job")
        .hold_next_repair();
    let mut lent = 0usize;
    let mut let_go = false;
    let mut quiet = 0;
    let mut asked = 0usize;
    loop {
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            asked += 1;
            serve(&mut pipeline, scenario, article).await;
        }
        if finished(&pipeline) {
            break;
        }
        let before = asked;
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        if finished(&pipeline) {
            break;
        }
        let (awaits_mail, repair_out) = pipeline
            .graph_jobs
            .get(&JOB)
            .map_or((false, false), |job| (job.awaits_mail(), job.repair_out()));
        if repair_out && !let_go {
            let internal = pipeline.jobs[&JOB]
                .working_dir
                .join(weaver_graph::names::INTERNAL_DIR);
            std::fs::remove_dir_all(&internal).unwrap();
            std::fs::write(&internal, b"").unwrap();
            hold.let_go();
            let_go = true;
        }
        if awaits_mail {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            // Each repair lent comes back once.
            if matches!(
                said.heard,
                crate::pipeline::graph::engine::Heard::Repaired(_)
            ) {
                lent += 1;
                assert!(lent < 3, "the repair was lent again and again");
            }
            pipeline.graph_run_said(said);
            continue;
        }
        if asked == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "job stalled at {:?}",
                job_status_for_assert(&pipeline, JOB)
            );
        } else {
            quiet = 0;
        }
    }
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    retire_pipeline_database(pipeline).await;
    (status, lent)
}

// What a job stopped while its repair was out came to.
pub struct ShutWhileRepairing {
    pub status: Option<JobStatus>,
    pub files: BTreeMap<String, Vec<u8>>,
    // The articles the job held in memory only when the drain ended.
    pub in_memory_after_drain: Vec<(u32, u32)>,
    // Every article the restored job asked for again.
    pub refetched: BTreeSet<(u32, u32)>,
}

// The job served as `run` serves it, and the pipeline stopped as a stop
// does (the drain) the first time a repair of the job is out on its thread,
// then restored and run to its end.
pub async fn run_shut_down_while_repairing(scenario: &Scenario) -> ShutWhileRepairing {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let mut in_memory = BTreeSet::new();
    let mut in_memory_after_drain = Vec::new();
    let mut asked_before = BTreeSet::new();
    let mut refetched = BTreeSet::new();
    let mut restarted = false;
    let mut quiet = 0;
    let mut asked = 0usize;
    loop {
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            asked += 1;
            if restarted {
                if asked_before.contains(&article) {
                    refetched.insert(article);
                }
            } else {
                asked_before.insert(article);
            }
            serve_work(&mut pipeline, scenario, &work).await;
        }
        if finished(&pipeline) {
            break;
        }
        let before = asked;
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        if finished(&pipeline) {
            break;
        }
        let (awaits_mail, repair_out) = pipeline
            .graph_jobs
            .get(&JOB)
            .map_or((false, false), |job| (job.awaits_mail(), job.repair_out()));
        if repair_out && !restarted {
            pipeline.drain().await;
            assert!(
                !pipeline.graph_jobs[&JOB].awaits_mail(),
                "the drain left the job's repair out on its thread"
            );
            in_memory_after_drain = pipeline.graph_jobs[&JOB].in_memory();
            (pipeline, _) =
                restart_heard(&temp_dir, pipeline, scenario, &mut in_memory, &mut |_| {}).await;
            crate::pipeline::tests::hear_rewalks(&mut pipeline, JOB).await;
            restarted = true;
            continue;
        }
        if awaits_mail {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            pipeline.graph_run_said(said);
            continue;
        }
        if take_retry(&mut pipeline).await {
            continue;
        }
        if asked == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "job stalled at {:?} (restarted {restarted})",
                job_status_for_assert(&pipeline, JOB)
            );
        } else {
            quiet = 0;
        }
    }
    assert!(restarted, "a repair went out before the job finished");
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    let mut files = BTreeMap::new();
    collect(&complete_dir, &complete_dir, &mut files);
    retire_pipeline_database(pipeline).await;
    ShutWhileRepairing {
        status,
        files,
        in_memory_after_drain,
        refetched,
    }
}

// What a job stopped with its loop frozen behind a repair came to.
pub struct FrozenAfterLend {
    pub shut: ShutWhileRepairing,
    // The bytes of `late`'s member the last checkpoint before the restart
    // covers, and the member's length.
    pub late_covered: u64,
    pub late_length: Option<i64>,
}

// Where `late`'s result is when the pipeline stops.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LateAtStop {
    // Still on its channel, for the drain to hear.
    OnItsChannel,
    // Taken by the loop's last turn before it saw the stop.
    TakenByLastTurn,
}

// As `run_shut_down_while_repairing`, with the loop frozen right after the
// lend as a hook held at `status.enter_verifying` freezes it: `late` is out
// on a lane when the repair goes out, the repair runs to its end with none
// of its mail heard, `late`'s result comes back, and only then is the mail
// put back and the pipeline drained.
pub async fn run_frozen_after_lend(
    scenario: &Scenario,
    late: (u32, u32),
    at_stop: LateAtStop,
) -> FrozenAfterLend {
    use crate::pipeline::graph::engine::Heard;
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let late_name = scenario.posts[late.0 as usize].name.clone();
    let mut in_memory = BTreeSet::new();
    let mut in_memory_after_drain = Vec::new();
    let mut asked_before = BTreeSet::new();
    let mut refetched = BTreeSet::new();
    let mut restarted = false;
    let mut held: Option<DownloadWork> = None;
    let (mut late_covered, mut late_length) = (0u64, None);
    let mut quiet = 0;
    let mut asked = 0usize;
    loop {
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            asked += 1;
            if restarted {
                if asked_before.contains(&article) {
                    refetched.insert(article);
                }
            } else {
                asked_before.insert(article);
                if article == late && held.is_none() {
                    held = Some(work);
                    continue;
                }
            }
            serve_work(&mut pipeline, scenario, &work).await;
        }
        if finished(&pipeline) {
            break;
        }
        let before = asked;
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        if finished(&pipeline) {
            break;
        }
        let (awaits_mail, repair_out) = pipeline
            .graph_jobs
            .get(&JOB)
            .map_or((false, false), |job| (job.awaits_mail(), job.repair_out()));
        if repair_out && !restarted {
            let late_work = held
                .take()
                .expect("the repair went out before the late article came");
            // `late` is out on a lane, as a lease books it.
            pipeline.hold_test_lane_works(vec![late_work.clone()], false);
            // Frozen: the repair runs to its end and nothing it says is heard.
            let mut kept = Vec::new();
            loop {
                let said = pipeline.graph_runs.recv().await.expect("the repair speaks");
                let repaired = matches!(said.heard, Heard::Repaired(_));
                kept.push(said);
                if repaired {
                    break;
                }
            }
            // Meanwhile the lane's result for `late` came back.
            let server = (0..)
                .find(|server| !late_work.exclude_servers.contains(*server))
                .unwrap();
            let decoded = article_decoded(&pipeline, JOB, scenario, late, server, None);
            pipeline
                .download_done_tx
                .send(crate::pipeline::DownloadResult {
                    lane_id: 0,
                    job_id: JOB,
                    runtime_generation: pipeline.pool_generation,
                    segment_id: late_work.segment_id,
                    data: Ok(crate::pipeline::DownloadPayload::Decoded(decoded)),
                    attempts: Vec::new(),
                    lane_observation: None,
                    source_server_idx: Some(server),
                    origin: crate::pipeline::DownloadResultOrigin::NormalPrimary,
                    retry_count: 0,
                    exclude_servers: late_work.exclude_servers,
                    release_connection_slot: false,
                    place: None,
                })
                .await
                .expect("the result channel is open");
            if at_stop == LateAtStop::TakenByLastTurn {
                // The last turn took it into its own list, then saw the stop
                // and ended: the list is handed on as the loop's end hands
                // it on.
                let taken = pipeline.take_ready_download_results_for_test();
                assert_eq!(taken.len(), 1, "the last turn took the late result");
                pipeline.hand_on_taken_results_at_stop(taken).await;
            }
            let written = pipeline.graph_runs.written();
            for said in kept {
                written.send(said).expect("the mail is open");
            }
            pipeline.drain().await;
            assert!(
                !pipeline.graph_jobs[&JOB].awaits_mail(),
                "the drain left the job's repair out on its thread"
            );
            in_memory_after_drain = pipeline.graph_jobs[&JOB].in_memory();
            (pipeline, _) =
                restart_heard(&temp_dir, pipeline, scenario, &mut in_memory, &mut |rows| {
                    if let Some(member) = rows
                        .members
                        .iter()
                        .find(|row| row.node == 0 && row.name == late_name)
                    {
                        late_length = member.length;
                        late_covered = rows
                            .coverage
                            .iter()
                            .filter(|row| row.node == member.node && row.member == member.member)
                            .map(|row| (row.end - row.start) as u64)
                            .sum();
                    }
                })
                .await;
            crate::pipeline::tests::hear_rewalks(&mut pipeline, JOB).await;
            restarted = true;
            continue;
        }
        if awaits_mail {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            pipeline.graph_run_said(said);
            continue;
        }
        if take_retry(&mut pipeline).await {
            continue;
        }
        if asked == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "job stalled at {:?} (restarted {restarted}, late held {})",
                job_status_for_assert(&pipeline, JOB),
                held.is_some()
            );
        } else {
            quiet = 0;
        }
    }
    assert!(restarted, "a repair went out before the job finished");
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    let mut files = BTreeMap::new();
    collect(&complete_dir, &complete_dir, &mut files);
    retire_pipeline_database(pipeline).await;
    FrozenAfterLend {
        shut: ShutWhileRepairing {
            status,
            files,
            in_memory_after_drain,
            refetched,
        },
        late_covered,
        late_length,
    }
}

// What the job announced of its repair and its end, in order.
pub fn repairs_and_end(events: &[PipelineEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            PipelineEvent::RepairComplete {
                job_id,
                slices_repaired,
            } if *job_id == JOB => Some(format!("RepairComplete {slices_repaired}")),
            PipelineEvent::JobCompleted { job_id } if *job_id == JOB => {
                Some("JobCompleted".to_string())
            }
            _ => None,
        })
        .collect()
}

// The job served as `run` serves it, and the pipeline taken down once, the
// first time the tree is done with its repair announced and the job's next
// completion check, which starts the move, has not run.
pub async fn run_restarted_once_done(scenario: &Scenario) -> RestartedDone {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let mut sent = pipeline.event_tx.subscribe();
    let mut events = Vec::new();
    let mut in_memory = BTreeSet::new();
    let mut restarted = false;
    let mut quiet = 0;
    let mut asked = 0usize;
    loop {
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            asked += 1;
            super::harness::serve(&mut pipeline, scenario, article).await;
        }
        if finished(&pipeline) {
            break;
        }
        // Down once the repair is announced and before the job's next
        // completion check starts its move.
        drain(&mut sent, &mut events);
        let announced = events.iter().any(
            |event| matches!(event, PipelineEvent::RepairComplete { job_id, .. } if *job_id == JOB),
        );
        let done = pipeline
            .graph_jobs
            .get(&JOB)
            .is_some_and(|job| job.phase() == crate::pipeline::graph::root::phase::RootPhase::Done);
        if !restarted && announced && done {
            (pipeline, sent) =
                restart_heard(&temp_dir, pipeline, scenario, &mut in_memory, &mut |_| {}).await;
            restarted = true;
            continue;
        }
        let before = asked;
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        if finished(&pipeline) {
            break;
        }
        if pipeline
            .graph_jobs
            .get(&JOB)
            .is_some_and(|job| job.awaits_mail())
        {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            pipeline.graph_run_said(said);
            continue;
        }
        if asked == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "restarted job stalled at {:?}",
                job_status_for_assert(&pipeline, JOB)
            );
        } else {
            quiet = 0;
        }
    }
    assert!(restarted, "the tree was done before the job finished");
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    drain(&mut sent, &mut events);
    let mut files = BTreeMap::new();
    collect(&complete_dir, &complete_dir, &mut files);
    retire_pipeline_database(pipeline).await;
    RestartedDone {
        status,
        files,
        events,
    }
}

// The job served as `run` serves it, and the pipeline taken down once, the
// first time the job has reported Repairing and then a phase past it that is
// not its end: a restart between its repair and its end.
pub async fn run_restarted_after_repairing(scenario: &Scenario) -> RestartedDone {
    use crate::pipeline::graph::root::phase::RootPhase;
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, complete_dir) =
        new_direct_pipeline_with_backlog(&temp_dir, backlog_base_bytes(), 1).await;
    scenario.prepare(&mut pipeline);
    insert_active_job(&mut pipeline, JOB, scenario.spec()).await;
    let mut sent = pipeline.event_tx.subscribe();
    let mut events = Vec::new();
    let mut in_memory = BTreeSet::new();
    let mut restarted = false;
    let mut quiet = 0;
    let mut asked = 0usize;
    let past_repair = |pipeline: &Pipeline| {
        pipeline.graph_jobs.get(&JOB).is_some_and(|job| {
            job.repair_reported()
                && !matches!(
                    job.reported_phase(),
                    None | Some(RootPhase::Repairing | RootPhase::Done)
                )
        })
    };
    loop {
        while let Some(work) = next_work(&mut pipeline, scenario) {
            let article = (
                work.segment_id.file_id.file_index,
                work.segment_id.segment_number,
            );
            asked += 1;
            super::harness::serve(&mut pipeline, scenario, article).await;
            if !restarted && past_repair(&pipeline) {
                break;
            }
        }
        if finished(&pipeline) {
            break;
        }
        if !restarted && past_repair(&pipeline) {
            // A run still out is heard where it stands, as a shutdown does.
            pipeline.drain().await;
            drain(&mut sent, &mut events);
            (pipeline, sent) =
                restart_heard(&temp_dir, pipeline, scenario, &mut in_memory, &mut |_| {}).await;
            restarted = true;
            continue;
        }
        let before = asked;
        if pipeline.jobs.contains_key(&JOB) {
            pipeline.check_job_completion(JOB).await;
        }
        pump_pipeline_runtime_queues(&mut pipeline).await;
        if finished(&pipeline) {
            break;
        }
        if pipeline
            .graph_jobs
            .get(&JOB)
            .is_some_and(|job| job.awaits_mail())
        {
            let said = pipeline.graph_runs.recv().await.expect("a live run speaks");
            pipeline.graph_run_said(said);
            continue;
        }
        if asked == before {
            quiet += 1;
            assert!(
                quiet < 3,
                "restarted job stalled at {:?}",
                job_status_for_assert(&pipeline, JOB)
            );
        } else {
            quiet = 0;
        }
    }
    assert!(
        restarted,
        "the job left repair for no other phase before its end"
    );
    let status = job_status_for_assert(&pipeline, JOB);
    pipeline.db.flush_write_queue().await.unwrap();
    drain(&mut sent, &mut events);
    let mut files = BTreeMap::new();
    collect(&complete_dir, &complete_dir, &mut files);
    retire_pipeline_database(pipeline).await;
    RestartedDone {
        status,
        files,
        events,
    }
}

pub fn member_check_bytes() -> u64 {
    crate::pipeline::graph::namespace::checked::so_far()
}

// The job served as `run` serves it, and taken down once, as a crash drops
// it, after a run refused to make the members it makes and before the job
// ends.
pub async fn run_restarted_after_refusal(scenario: &Scenario) -> Restarted {
    run_restarting_at_inspecting(scenario, &mut |_| {}, Down::RunRefused, &|_| false).await
}
