// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How a job's files reach the disk: through the writer of the volume each
// lies on. The job's records of its files run ahead of the disk by what
// those writers still hold, so everything that needs the two to agree, a
// checkpoint, a read of a file by its path, a move or the job's end, waits
// for the job's barrier first.

use std::sync::Arc;
use weaver_server_disk::operations::disk::NameRules;
use weaver_server_disk::operations::disk::volume::LoopSite;

use crate::JobId;
use crate::jobs::model::JobStatus;
use crate::operations::StorageCapacity;
use crate::operations::VolumeBuffers;
use crate::pipeline::Pipeline;
use crate::pipeline::download::volume_pace::{VolumeIntake, intake_of};
use crate::pipeline::graph::job::GraphError;
use crate::pipeline::graph::job::GraphJob;
use crate::pipeline::graph::leaf::LeafError;
use crate::pipeline::graph::namespace::WriteError;
use weaver_server_disk::operations::disk::volume::{Reservation, Volume};
use weaver_server_disk::operations::disk::writer::{
    Barrier, Credit, DiskOwner, Failure, Owner, Prepaid, Stand, Submitter, VolumeWriters,
};
use weaver_server_disk::store::{Disk, Location};

// The volumes' writers as the pipeline writes through them: the writers
// the process shares, and the pipeline's place among their owners. Every
// submitter the pipeline takes is its own, so its jobs' failures and the
// wakes it asks for come back to it.
pub struct PipelineWriters {
    writers: Arc<VolumeWriters>,
    owner: Owner,
}

impl PipelineWriters {
    // Write through `writers` as the pipeline: a job's failure comes as
    // mail on `mail`, and room on a volume as a message on `rooms`.
    pub(crate) fn new(
        writers: Arc<VolumeWriters>,
        mail: tokio::sync::mpsc::UnboundedSender<crate::pipeline::graph::engine::Said>,
        rooms: tokio::sync::mpsc::UnboundedSender<()>,
    ) -> Self {
        let owner = writers.owner(Arc::new(PipelineOwner { mail, rooms }));
        Self { writers, owner }
    }

    // The way to write to `volume` for the job `key`.
    pub(crate) fn submitter(&self, volume: &Arc<Volume>, key: u64) -> Arc<Submitter> {
        self.writers.submitter(volume, key, &self.owner)
    }

    // Take the wake asked for on `volume`, as the loop lowers its count:
    // whether the pipeline asked for it. Any other owner that asked is
    // told.
    pub(crate) fn take_wake(&self, volume: &Volume) -> bool {
        self.writers.take_wake(volume, &self.owner)
    }

    // Move `bytes` of `from` ahead of the writes the loop is about to queue
    // in this step: they take them first (`Owner::prepay`).
    pub(crate) fn prepay(&self, from: &mut Reservation, bytes: u64) -> Prepaid {
        self.owner.prepay(from, bytes)
    }
}

// A volume's limits as the loop leases articles against them. The loop
// both leases and writes, so its leases keep one write piece of the hard
// limit for its writes (`Volume::write_piece`): those always find room
// once the writer has written what it holds.
pub trait VolumeLeases {
    // The loop's share of the hard limit: what leases leave free for it.
    fn loop_share(&self) -> u64;
    // The bytes below which leases are granted: the hard limit less the
    // loop's share. `u64::MAX` when the volume is not sized.
    fn lease_limit(&self) -> u64;
    // The bytes a lease may still take, beside what the volume counts
    // besides carried bytes (`Volume::uncarried_bytes`), as it grants.
    fn lease_room(&self) -> u64;
}

impl VolumeLeases for Volume {
    fn loop_share(&self) -> u64 {
        self.write_piece()
    }

    fn lease_limit(&self) -> u64 {
        let (_, hard) = self.buffer_limits();
        if hard == u64::MAX {
            return u64::MAX;
        }
        hard.saturating_sub(self.loop_share())
    }

    fn lease_room(&self) -> u64 {
        self.lease_limit().saturating_sub(self.uncarried_bytes())
    }
}

impl std::ops::Deref for PipelineWriters {
    type Target = VolumeWriters;

    fn deref(&self) -> &VolumeWriters {
        &self.writers
    }
}

// What the pipeline hears from the writers. A failure is the job's to
// hear, with its other mail. Room tells the loop a volume it stopped
// dispatch for fell below its line, or that a failure may have freed one.
// A pipeline that has gone hears nothing, and needs to.
struct PipelineOwner {
    mail: tokio::sync::mpsc::UnboundedSender<crate::pipeline::graph::engine::Said>,
    rooms: tokio::sync::mpsc::UnboundedSender<()>,
}

impl DiskOwner for PipelineOwner {
    fn failed(&self, failure: Failure) {
        let _ = self.mail.send(crate::pipeline::graph::engine::Said {
            scope: failure.key,
            node: weaver_graph::NodeId::ROOT,
            generation: 0,
            heard: crate::pipeline::graph::engine::Heard::DiskFailed(Box::new(failure)),
        });
    }

    fn room(&self) {
        let _ = self.rooms.send(());
    }
}

// The volumes of a job as a thread off the loop read them: none, for a job
// whose directories are asked after from memory.
#[derive(Default)]
pub struct ReadVolumes {
    // Those of the directories it writes to.
    pub at: Vec<(Location, Arc<Volume>)>,
    // That of the folder it delivers into, as that is known now. The job
    // writes nothing there before its move, so it only has a say in the
    // names the job's files take.
    pub lands_on: Option<Arc<Volume>>,
}

// The writers of the volumes `working_dir` and `output_dir` lie on, for the
// job `key`. `buffers` counts the job among those writing to each volume
// until the last copy of the job's disk is dropped, and sizes the volumes'
// buffer limits as a volume gains its first job or loses its last. A
// directory `read` holds takes the volume read for it: memory may have
// forgotten the path since, and would answer the stand-in of an unknown
// device, whose limits are its own, so the job's writes would not count
// against the limit of the volume they land on.
#[allow(clippy::too_many_arguments)]
pub fn job_disk(
    writers: &PipelineWriters,
    capacity: &StorageCapacity,
    probes: &VolumeProbes,
    key: u64,
    working_dir: &Location,
    output_dir: Option<&Location>,
    buffers: &Arc<VolumeBuffers>,
    read: &ReadVolumes,
) -> JobDisk {
    let volume_of = |dir: &Location| {
        read.at
            .iter()
            .find(|(at, _)| at == dir)
            .map_or_else(|| capacity.volume(dir), |(_, volume)| Arc::clone(volume))
    };
    let volume = volume_of(working_dir);
    // The volume's read turns are made for the kind the owner holds for it,
    // from memory, the first time anyone asks: the job's readers take them
    // (`Volume::read_turns`).
    capacity.volume_reads(&volume);
    let mut writing = Writing {
        buffers: Arc::clone(buffers),
        volumes: Vec::with_capacity(2),
    };
    writing.join(&volume);
    // The job holds the volume before the probe is queued: a volume held
    // and not written to yet keeps its probe for later.
    let working = writers.submitter(&volume, key);
    probes.first_seen(writers, &writers.owner, &volume, working_dir);
    let output = output_dir.and_then(|dir| {
        let other = volume_of(dir);
        (!Arc::ptr_eq(&other, &volume)).then(|| {
            writing.join(&other);
            capacity.volume_reads(&other);
            let output = writers.submitter(&other, key);
            probes.first_seen(writers, &writers.owner, &other, dir);
            (dir.clone(), output)
        })
    });
    JobDisk {
        working,
        output,
        lands_on: read.lands_on.clone(),
        _writing: Some(Arc::new(writing)),
    }
}

// A job's place among those writing to its volumes, held by every copy of
// its disk and given up when the last is dropped.
struct Writing {
    buffers: Arc<VolumeBuffers>,
    volumes: Vec<Arc<Volume>>,
}

impl Writing {
    fn join(&mut self, volume: &Arc<Volume>) {
        self.buffers.joined(volume);
        self.volumes.push(Arc::clone(volume));
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        for volume in &self.volumes {
            self.buffers.left(volume);
        }
    }
}

impl std::fmt::Debug for Writing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writing")
            .field("volumes", &self.volumes.len())
            .finish()
    }
}

type Probe = Box<dyn FnOnce() -> std::io::Result<()> + Send>;

// What makes a volume's probe, given a directory on it that is there.
type MakeProbe = dyn Fn(Arc<Volume>, Location) -> Probe + Send + Sync;

// What gives each volume its first write rate: the first time a job is
// given a volume's writer, the volume's probe is left with that writer for
// when it has nothing queued, and never again for that volume: the job's
// first writes and its first read do not stand behind the probe. It runs
// the first time the writer runs out of work, on the volume's thread;
// nothing here looks at a disk.
pub struct VolumeProbes {
    // The probe of a volume, given a directory on it that is there.
    probe: Option<Arc<MakeProbe>>,
    // The volumes whose probe was queued: one entry for each device.
    seen: std::sync::Mutex<Vec<Arc<Volume>>>,
}

impl VolumeProbes {
    // Probes that read and keep their figures in `store`.
    pub(crate) fn stored(store: Arc<weaver_server_disk::operations::disk::ProbeStore>) -> Self {
        Self::with(move |volume, dir| {
            Box::new(weaver_server_disk::operations::disk::probe_once(
                volume,
                dir,
                Arc::clone(&store),
            ))
        })
    }

    pub fn with(probe: impl Fn(Arc<Volume>, Location) -> Probe + Send + Sync + 'static) -> Self {
        Self {
            probe: Some(Arc::new(probe)),
            seen: Default::default(),
        }
    }

    // No volume is probed.
    pub(crate) fn none() -> Self {
        Self {
            probe: None,
            seen: Default::default(),
        }
    }

    pub fn first_seen(
        &self,
        writers: &VolumeWriters,
        owner: &Owner,
        volume: &Arc<Volume>,
        dir: &Location,
    ) {
        let Some(probe) = &self.probe else {
            return;
        };
        // What the network gives a share now says nothing of what it gives
        // later, so none is measured.
        if dir.share_key().is_some() {
            return;
        }
        {
            let mut seen = self
                .seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if seen.iter().any(|known| Arc::ptr_eq(known, volume)) {
                return;
            }
            seen.push(Arc::clone(volume));
        }
        let (probe, probed, under) = (Arc::clone(probe), Arc::clone(volume), dir.clone());
        writers.volume_submitter(volume, owner).when_idle(move || {
            // The probe writes through a path of its own.
            if let Some(dir) = probed_dir(&under) {
                let _ = probe(probed, dir)();
            }
        });
    }
}

// Where the probe of the volume a job's folder `job_dir` lies on writes:
// the nearest directory above that folder that is there, read on the
// volume's thread. Never the job's folder itself, which the job lists,
// moves and removes as its own, nor anything inside it. A job's folder is
// one of the intermediate root, or of a destination's `.weaver-staging`,
// so this is that root or that staging root, on the volume the job writes
// to, and as writable as the job's folder had to be to be made there.
pub fn probed_dir(job_dir: &Location) -> Option<Location> {
    let mut dir = job_dir.clone();
    while dir.pop() {
        if Disk::local()
            .stat_blocking(&dir)
            .is_ok_and(|found| found.is_folder())
        {
            return Some(dir);
        }
    }
    None
}

// A test's say over how the pipelines it builds write: one thread per
// volume, as outside tests, instead of each operation as it is submitted.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub mod threads {
    use std::sync::atomic::{AtomicBool, Ordering};

    static ASKED: AtomicBool = AtomicBool::new(false);

    tokio::task_local! {
        static THREADED_WRITERS: ();
    }

    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(crate) async fn with_real_writers<F: std::future::Future>(fixture: F) -> F::Output {
        THREADED_WRITERS.scope((), fixture).await
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub struct Threads(());

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn real() -> Threads {
        ASKED.store(true, Ordering::SeqCst);
        Threads(())
    }

    pub(crate) fn asked() -> bool {
        THREADED_WRITERS.try_with(|()| ()).is_ok() || ASKED.load(Ordering::SeqCst)
    }

    // The writers a pipeline under test writes through: each operation
    // run as it is submitted, so the test reads its files right after it
    // writes them, unless the test asked for a thread per volume.
    pub(crate) fn writers() -> std::sync::Arc<crate::operations::VolumeWriters> {
        std::sync::Arc::new(if asked() {
            crate::operations::VolumeWriters::new()
        } else {
            crate::operations::VolumeWriters::unthreaded()
        })
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    impl Drop for Threads {
        fn drop(&mut self) {
            ASKED.store(false, Ordering::SeqCst);
        }
    }
}

impl Pipeline {
    // What the volumes the job writes to ask of the lanes fetching for it:
    // the most held back of them. Each volume is read against its own
    // limits.
    pub fn volume_intake(&self, job_id: JobId) -> VolumeIntake {
        self.graph_jobs
            .get(&job_id)
            .and_then(|graph| graph.disk())
            .map_or(VolumeIntake::Open, JobDisk::intake)
    }

    // The bytes the job's volumes may still lease below their lease limits
    // (`VolumeLeases::lease_room`), the least of them. `None` when the job writes
    // through no writer or none of its volumes is sized.
    pub(in crate::pipeline) fn volume_room(&self, job_id: JobId) -> Option<u64> {
        let disk = self.graph_jobs.get(&job_id)?.disk()?;
        disk.each()
            .filter_map(|submitter| {
                let volume = submitter.volume();
                let (_, hard) = volume.buffer_limits();
                (hard != u64::MAX).then(|| volume.lease_room())
            })
            .min()
    }

    // Whether every volume the job writes to counts nothing besides held
    // bytes its queuing threads carry (`Volume::uncarried_bytes`): each
    // grants one article then, whatever its size (`Volume::grant`).
    pub(in crate::pipeline) fn volume_counts_nothing(&self, job_id: JobId) -> bool {
        self.graph_jobs
            .get(&job_id)
            .and_then(|graph| graph.disk())
            .is_some_and(|disk| {
                disk.each()
                    .all(|submitter| submitter.volume().uncarried_bytes() == 0)
            })
    }

    // Whether a volume the job writes to counts its lease limit or more.
    // Dispatch for the job stops while one does, and whatever brings it
    // below wakes dispatch.
    pub fn volume_holds_budget(&self, job_id: JobId) -> bool {
        let held = self.volume_intake(job_id) == VolumeIntake::Stopped;
        if held {
            self.volume_budget_held
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        held
    }

    // The limits of every volume were sized on other numbers, or a
    // volume's unwritten bytes fell to the line dispatch asked to be woken
    // at: dispatch that stopped for a volume looks again.
    pub(in crate::pipeline) fn volume_room_changed(&mut self) {
        if self
            .volume_budget_held
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            self.download_dispatch_wake = true;
        }
    }

    // A stopped job has nothing left out, on a thread or with a volume's
    // writer: it goes, and the end that waited for it is carried out.
    pub(in crate::pipeline) fn finish_graph_retirement(&mut self, job_id: JobId) {
        let mut graph = self.retiring_graph_jobs.remove(&job_id);
        if let Some(ticket) = graph.as_mut().and_then(GraphJob::forget_slot) {
            self.graph_status.repairs.release(ticket);
        }
        // A job held for a full disk may go on now its old graph has
        // nothing out.
        self.wake_full_disk();
        match self.pending_graph_terminals.remove(&job_id) {
            Some(crate::pipeline::health::PendingGraphTerminal::Failed(pending)) => {
                let cancelling = self.shared_state.queue.read(|inner| {
                    inner
                        .jobs
                        .iter()
                        .any(|row| row.id == job_id && row.intents.cancelled.is_some())
                });
                // Retirement blocks readmission; never apply an old
                // failure to a job that no longer has its failed state.
                if self.jobs.get(&job_id).is_some_and(|state| {
                    matches!(&state.status, JobStatus::Failed { error } if error == &pending.failure)
                }) {
                    if let Some(graph) = graph {
                        self.graph_jobs.insert(job_id, graph);
                    }
                    if cancelling {
                        // The archive reply decides whether cancellation
                        // wins. Worker completion must not race it into
                        // failure cleanup or a second history write.
                        self.pending_graph_terminals.insert(
                            job_id,
                            crate::pipeline::health::PendingGraphTerminal::Failed(pending),
                        );
                    } else {
                        self.continue_job_failure(job_id, pending);
                    }
                }
            }
            Some(crate::pipeline::health::PendingGraphTerminal::Cancelled {
                cleanup,
                keep_files,
            }) => {
                drop(graph);
                self.finish_cancelled_job(*cleanup, keep_files);
            }
            None => {}
        }
        self.download_dispatch_wake = true;
    }

    // The volumes' writers returned what the job had submitted when a
    // checkpoint or its end began to wait: the checkpoint may go, and a
    // stopped job that waited only for its last file operation ends.
    pub fn graph_disk_returned(&mut self, job_id: JobId) {
        let mail = self.graph_runs.written();
        if let Some(graph) = self
            .graph_jobs
            .get(&job_id)
            .or_else(|| self.retiring_graph_jobs.get(&job_id))
        {
            graph.pending().queue_released(&self.db, job_id, &mail);
        }
        if self.retiring_graph_jobs.contains_key(&job_id) {
            self.settle_graph_retirement(job_id);
            self.wake_repair_waiters();
            self.wake_memory_waiters();
        }
        self.retry_move_after_disk(job_id, false);
    }

    // A stopped job after something of it was heard: it goes when nothing
    // holds it any more. One held only by file operations its volumes'
    // writers still have is told when they returned, and is asked after
    // again then. The operations are whatever is queued now: mail heard
    // after the job stopped may have queued more than its stop waited for.
    pub(in crate::pipeline) fn settle_graph_retirement(&mut self, job_id: JobId) {
        let Some(graph) = self.retiring_graph_jobs.get(&job_id) else {
            return;
        };
        if !graph.holds_retirement() {
            self.finish_graph_retirement(job_id);
        } else if !graph.awaits_mail()
            && let Some(disk) = graph.disk()
        {
            disk.barrier()
                .then_tell_of_the_rest(job_id, &self.graph_runs.written());
        }
    }

    // Hear every word of room from the writers that is waiting. Whether
    // any was.
    pub(in crate::pipeline) fn hear_volume_rooms(&mut self) -> bool {
        let mut heard = false;
        while let Ok(()) = self.volume_rooms.try_recv() {
            heard = true;
            self.volume_room_heard();
        }
        heard
    }

    // A volume's writer could not complete an operation on one of a job's
    // files. A failed write fails its job as a write the job made itself
    // would, and a refused name skips its member. A refusal that names no
    // member to skip, or a member an object reads, stands as a failure.
    pub(in crate::pipeline) fn graph_disk_failed(&mut self, failure: Failure) {
        let job_id = JobId(failure.key);
        let refused =
            failure.creating && failure.error.kind() == std::io::ErrorKind::InvalidFilename;
        if self.retiring_graph_jobs.contains_key(&job_id) {
            self.retiring_disk_failed(job_id, failure, refused);
            return;
        }
        let Some(graph) = self.graph_jobs.get_mut(&job_id) else {
            return;
        };
        if refused {
            let skipped = match failure.file {
                Some(file) => graph.name_refused(file),
                None => Ok(false),
            };
            // What the waiting checkpoints say of the file is undone by
            // the next one, and they are written only with it.
            graph.pending().await_correction();
            if let Some(disk) = graph.disk() {
                disk.heard_refusal(&failure.path);
            }
            match skipped {
                Ok(false) => {}
                skipped => {
                    self.after_graph_result(job_id, skipped.map(|_| ()));
                    self.retry_move_after_disk(job_id, true);
                    return;
                }
            }
        }
        // A write the disk had no room for holds the job until it has room,
        // as one the job made itself would: the error names the device.
        let device = graph.device_of(&failure.path);
        tracing::warn!(
            job_id = job_id.0,
            path = %failure.path,
            error = %failure.error,
            "a volume's writer could not complete a file operation"
        );
        self.moves_awaiting_disk.remove(&job_id);
        self.after_graph_result(job_id, Err(disk_error(failure, device)));
    }

    // The same for a job that was stopped while the operation was queued.
    // Its last checkpoints waited for that operation and say more than the
    // disk holds: they are dropped, so a restore reads the last one the
    // disk bore out and fetches the rest again, and whoever waited for
    // their commit hears it will not come. A refused name is met again by
    // the job's next run, which skips the member then. Anything else ends
    // the job Failed once the rest of its retirement is over.
    fn retiring_disk_failed(&mut self, job_id: JobId, failure: Failure, refused: bool) {
        let Some(graph) = self.retiring_graph_jobs.get(&job_id) else {
            return;
        };
        graph.pending().disk_failed();
        if refused {
            if let Some(disk) = graph.disk() {
                disk.heard_refusal(&failure.path);
            }
            return;
        }
        tracing::warn!(
            job_id = job_id.0,
            path = %failure.path,
            error = %failure.error,
            "a volume's writer could not complete a file operation of a stopped job"
        );
        let device = graph.device_of(&failure.path);
        self.fail_job_on_extraction_error(job_id, disk_error(failure, device).into_extraction());
    }

    // A delivery that waited for the job's file operations looks again:
    // after a failure's report, or once the barrier it waits on returned.
    // The job's other mail of returned operations, a checkpoint's, comes
    // while the delivery's own operations are still out and starts nothing.
    fn retry_move_after_disk(&mut self, job_id: JobId, reported: bool) {
        let due = self
            .moves_awaiting_disk
            .get(&job_id)
            .is_some_and(|barrier| reported || barrier.returned());
        if due {
            self.moves_awaiting_disk.remove(&job_id);
            self.schedule_job_completion_check(job_id);
        }
    }

    // A volume's writer says there may be room: a volume dispatch was
    // stopped for fell below its line, or an operation failed and may have
    // freed one. Its failures came first, as mail. Dispatch that stopped
    // for a volume looks again.
    pub fn volume_room_heard(&mut self) {
        self.volume_room_changed();
    }
}

fn disk_error(failure: Failure, device: crate::pipeline::graph::limits::Device) -> GraphError {
    GraphError::Write(WriteError::Leaf(LeafError::Io {
        path: failure.path,
        source: failure.error,
        device,
    }))
}

#[derive(Clone, Debug)]
pub struct JobDisk {
    // The volume the working directory lies on.
    working: Arc<Submitter>,
    // Where the delivered files lie and their volume, when it is another.
    output: Option<(Location, Arc<Submitter>)>,
    // The volume of the folder the job delivers into, as its disk was made.
    lands_on: Option<Arc<Volume>>,
    // The job's place among those writing to its volumes, when the volumes'
    // buffer limits are kept for it.
    _writing: Option<Arc<Writing>>,
}

impl JobDisk {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn new(working: Arc<Submitter>, output: Option<(Location, Arc<Submitter>)>) -> Self {
        Self {
            working,
            output,
            lands_on: None,
            _writing: None,
        }
    }

    // Count `bytes` on every volume the job writes to, standing still on the
    // calling thread until each has them below its hard limit: what a
    // thread that produces the job's output hands the loop with the bytes
    // (`Credit::reserve`). Never the loop's own wait.
    pub(crate) fn reserve_ahead(&self, bytes: u64, stand: Stand) -> Credit {
        Credit::reserve(self.each(), bytes, stand)
    }

    // The same for the loop, which never stands: `None` when a volume
    // refuses the bytes now (`Credit::try_reserve`). A stop keeps the
    // volumes' limits until its end, as the loop's own writes do.
    pub(crate) fn try_reserve(&self, bytes: u64) -> Option<Credit> {
        Credit::try_reserve(self.each(), bytes, Stand::UntilStopsEnd)
    }

    // The writer of the volume a file under `root` lies on.
    pub fn under(&self, root: &Location) -> &Arc<Submitter> {
        match &self.output {
            Some((output, submitter)) if root.lies_in(output) => submitter,
            _ => &self.working,
        }
    }

    pub fn working(&self) -> &Arc<Submitter> {
        &self.working
    }

    pub(crate) fn each(&self) -> impl Iterator<Item = &Arc<Submitter>> {
        std::iter::once(&self.working).chain(self.output.iter().map(|(_, submitter)| submitter))
    }

    // The names the job's folders take: those of the strictest of the
    // volumes it writes to and the one it delivers to, from memory.
    pub fn name_rules(&self) -> weaver_graph::NameRules {
        let rules = self
            .each()
            .map(|submitter| submitter.volume())
            .chain(&self.lands_on)
            .map(|volume| volume.name_rules())
            .fold(NameRules::HOST, NameRules::stricter);
        match rules {
            NameRules::Portable => weaver_graph::NameRules::Portable,
            NameRules::Windows => weaver_graph::NameRules::Windows,
        }
    }

    // Everything the job submitted so far, on every volume it writes to.
    pub fn barrier(&self) -> JobBarrier {
        JobBarrier(self.each().map(|submitter| submitter.barrier()).collect())
    }

    // The loop's own wait on a volume's hard limit, before the next slice
    // of a repair's or a replay's output is read back and said again: the
    // loop stands still until every volume the job writes to has its share
    // of room (`VolumeLeases::loop_share`), so the slice is read only once it can
    // be queued within the limit. Counted as a loop wait on the volume.
    //
    // A stop does not end the wait: what the loop says again while the
    // owner stops is held to the limit like any other. It ends at the end
    // the stop gives its volumes; false then, and the caller queues no
    // more of the job.
    #[must_use]
    pub(crate) fn loop_wait_below(&self, site: LoopSite) -> bool {
        self.each().all(|submitter| {
            let share = submitter.volume().loop_share();
            submitter.wait_room(site, share)
        })
    }

    // Whether a wait of the loop on one of the job's volumes was given up
    // at the end of a stop (`Submitter::gave_up`): the step that made it,
    // and every later one, stands on bytes that are not written.
    pub fn left_at_stop(&self) -> bool {
        self.each().any(|submitter| submitter.gave_up())
    }

    // Whether the owner is stopping on one of the job's volumes
    // (`Submitter::stopping`): a wait aside there ends at once.
    pub fn stopping(&self) -> bool {
        self.each().any(|submitter| submitter.stopping())
    }

    // What the volumes the job writes to ask of its lanes: the most held
    // back of them, each read against its own limits.
    pub fn intake(&self) -> VolumeIntake {
        self.each()
            .map(|submitter| intake_of(submitter.volume()))
            .fold(VolumeIntake::Open, |most, intake| match (most, intake) {
                (VolumeIntake::Stopped, _) | (_, VolumeIntake::Stopped) => VolumeIntake::Stopped,
                _ => VolumeIntake::Open,
            })
    }

    // Whether everything the job submitted has returned, failed or not.
    pub fn quiet(&self) -> bool {
        self.each().all(|submitter| submitter.barrier().returned())
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn failed(&self) -> bool {
        self.each().any(|submitter| submitter.failed())
    }

    pub(crate) fn heard_refusal(&self, root: &Location) {
        self.under(root).heard_refusal();
    }

    // The job is done with its files: nothing still queued for them runs.
    // The barrier passes once nothing of the job can touch the disk again.
    pub(crate) fn abandon(&self) -> JobBarrier {
        JobBarrier(self.each().map(|submitter| submitter.abandon()).collect())
    }
}

// What a test runs between the two looks `JobBarrier::passed_or_tell` takes
// at a barrier, on the thread that takes them: once, then it is gone.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub mod between_looks {
    use std::cell::RefCell;

    thread_local! {
        static RUN: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub fn set(run: impl FnOnce() + 'static) {
        RUN.with(|slot| *slot.borrow_mut() = Some(Box::new(run)));
    }

    pub(super) fn run() {
        let run = RUN.with(|slot| slot.borrow_mut().take());
        if let Some(run) = run {
            run();
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct JobBarrier(Vec<Barrier>);

impl JobBarrier {
    // Every operation behind it returned and none failed.
    pub fn passed(&self) -> bool {
        self.0.iter().all(Barrier::passed)
    }

    // Run `run` as the operations behind it return, on each volume's own
    // thread or here when they already have: once per volume, so it must
    // not mind running twice, and it must not hold the thread up.
    pub(crate) fn then(&self, run: impl Fn() + Send + Sync + 'static) {
        let run = Arc::new(run);
        for barrier in &self.0 {
            let run = Arc::clone(&run);
            barrier.then(move || run());
        }
    }

    // Ready once every operation behind it returned, failed or not, for a
    // task off the loop. A volume's writer that has gone returns nothing
    // more, and is not waited for.
    pub(crate) fn returned_later(&self) -> impl std::future::Future<Output = ()> + Send + use<> {
        let heard: Vec<_> = self
            .0
            .iter()
            .map(|barrier| {
                let (tell, heard) = tokio::sync::oneshot::channel();
                barrier.then(move || {
                    let _ = tell.send(());
                });
                heard
            })
            .collect();
        async move {
            for heard in heard {
                let _ = heard.await;
            }
        }
    }

    // The job hears `DiskReturned` once the operations behind it returned.
    pub(crate) fn then_tell(
        &self,
        job_id: JobId,
        mail: &tokio::sync::mpsc::UnboundedSender<crate::pipeline::graph::engine::Said>,
    ) {
        let mail = mail.clone();
        self.then(move || {
            let _ = mail.send(crate::pipeline::graph::engine::Said {
                scope: job_id.0,
                node: weaver_graph::NodeId::ROOT,
                generation: 0,
                heard: crate::pipeline::graph::engine::Heard::DiskReturned,
            });
        });
    }

    // Whether the barrier has passed, for a job that steps back when it has
    // not and starts again on its mail: when it has not, the job hears
    // `DiskReturned` once the operations behind it returned, unless they
    // already had, failed or refused, which their own report says. Whether
    // they returned is looked at once, before whether the barrier passed:
    // operations that return on a volume's thread between the two looks
    // then either pass the barrier here or are told of. Looked at the other
    // way round, they left a barrier that had not passed and asked for no
    // mail, and the job waited for a mail that never came.
    pub fn passed_or_tell(
        &self,
        job_id: JobId,
        mail: &tokio::sync::mpsc::UnboundedSender<crate::pipeline::graph::engine::Said>,
    ) -> bool {
        let returned = self.returned();
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        between_looks::run();
        if self.passed() {
            return true;
        }
        if !returned {
            self.then_tell(job_id, mail);
        }
        false
    }

    // As `then_tell`, asking only the volumes whose operations are still
    // out: a job that asks again each time it hears is not answered at once
    // by a volume that already returned while another has not. The job
    // hears once when none is out.
    pub(crate) fn then_tell_of_the_rest(
        &self,
        job_id: JobId,
        mail: &tokio::sync::mpsc::UnboundedSender<crate::pipeline::graph::engine::Said>,
    ) {
        let tell = {
            let mail = mail.clone();
            move || {
                let _ = mail.send(crate::pipeline::graph::engine::Said {
                    scope: job_id.0,
                    node: weaver_graph::NodeId::ROOT,
                    generation: 0,
                    heard: crate::pipeline::graph::engine::Heard::DiskReturned,
                });
            }
        };
        let mut asked = false;
        for barrier in self.0.iter().filter(|barrier| !barrier.returned()) {
            asked = true;
            barrier.then(tell.clone());
        }
        if !asked {
            tell();
        }
    }

    // Every operation behind it returned, failed or not.
    pub fn returned(&self) -> bool {
        self.0.iter().all(Barrier::returned)
    }

    // Whether a test holds a volume behind it.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(crate) fn test_held(&self) -> bool {
        self.0.iter().any(Barrier::test_held)
    }

    // Wait until every operation behind it returned, on a thread the loop
    // does not wait for: a repair, a check or a replay on its own thread.
    pub fn wait_aside(&self) {
        for barrier in &self.0 {
            barrier.wait_aside();
        }
    }

    // What a thread asks after `wait_aside`: whether it must read nothing
    // back. See `Barrier::unwritten`.
    pub fn unwritten(&self) -> bool {
        self.0.iter().any(Barrier::unwritten)
    }

    // Wait until every operation behind it returned, counted against the
    // loop.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn wait(&self, site: LoopSite) {
        for barrier in &self.0 {
            barrier.wait(site);
        }
    }

    // Wait until every operation behind it returned, on a thread that is
    // not the loop: not counted as a wait of any kind.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn wait_returned(&self) {
        for barrier in &self.0 {
            let (returned, heard) = std::sync::mpsc::channel();
            barrier.then(move || {
                let _ = returned.send(());
            });
            heard
                .recv()
                .expect("the volume's thread tells what returned");
        }
    }
}
